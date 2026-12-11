package com.xiaozhi.service.protocol

import com.fasterxml.jackson.databind.JsonNode
import com.xiaozhi.service.ai.asr.StreamingAsrSession
import com.xiaozhi.service.ai.audio.OpusStreamDecoder
import com.xiaozhi.service.ai.llm.LlmToolDefinition
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.CoroutineName
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import org.slf4j.LoggerFactory
import java.io.ByteArrayOutputStream
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference

/**
 * 单路 WebSocket 连接上下文：
 * - 显式状态机 StateFlow<DeviceSessionState>
 * - 对话轮次 turnJob = SupervisorJob(sessionJob) 协程树隔离，支持 100ms 级打断清理
 * - 同步创建有界流式 ASR 帧缓冲 Channel，彻底消除 listen(start) 握手前 200ms 丢帧吞字
 * - 双向 MCP JSON-RPC 2.0 挂起路由表与动态发现的端侧硬件工具清单
 */
class SessionContext(
    val wsSessionId: String,
    initialAudioParams: AudioParams = AudioParams(),
    dispatcher: CoroutineDispatcher = Dispatchers.Default,
) {
    private val log = LoggerFactory.getLogger(javaClass)

    private val sessionJob = SupervisorJob()
    val sessionScope: CoroutineScope = CoroutineScope(sessionJob + dispatcher + CoroutineName("ws-session-$wsSessionId"))

    private val _state = MutableStateFlow<DeviceSessionState>(DeviceSessionState.Idle)
    val state: StateFlow<DeviceSessionState> = _state.asStateFlow()

    @Volatile
    var macAddress: String? = null

    @Volatile
    var chatSessionKey: String? = null

    @Volatile
    var voiceOverride: String? = null

    @Volatile
    var systemPromptOverride: String? = null

    @Volatile
    var audioParams: AudioParams = initialAudioParams

    /** ESP32 端侧通过 MCP tools/list 上报的硬件工具清单 */
    @Volatile
    var discoveredDeviceTools: List<LlmToolDefinition> = emptyList()

    /** 由 WebSocket 接入层注入的端侧 MCP 工具调用回调，实现 Service 与传输层解耦 */
    @Volatile
    var deviceMcpInvoker: (suspend (McpToolCall) -> String)? = null

    /** 确保单路连接上 WebSocket 发送严格有序且无并发冲突 */
    val sendMutex: Mutex = Mutex()

    private val activeTurnRef = AtomicReference<TurnHandle?>(null)
    private val activeAsrRef = AtomicReference<ActiveAsrHandle?>(null)
    private val executedIdempotencyKeys = ConcurrentHashMap.newKeySet<String>()
    private val pendingMcpRpc = ConcurrentHashMap<String, CompletableDeferred<JsonNode>>()
    private val mcpRpcIdCounter = AtomicInteger(1)

    private val uplinkAudioLock = Any()
    private val uplinkAudioFrames = mutableListOf<ByteArray>()
    private val uplinkRawBuffer = ByteArrayOutputStream()
    private var uplinkTotalBytes = 0

    companion object {
        private const val MAX_UPLINK_AUDIO_BYTES = 5 * 1024 * 1024
    }

    fun memoryKey(): String = macAddress?.takeIf { it.isNotBlank() } ?: wsSessionId

    fun transitionTo(target: DeviceSessionState): Boolean {
        val current = _state.value
        if (!current.canTransitionTo(target)) {
            log.warn(
                "Rejected invalid state transition for wsSessionId={}: {} -> {}",
                wsSessionId,
                current.name,
                target.name,
            )
            return false
        }
        _state.value = target
        log.debug("State transition wsSessionId={}: {} -> {}", wsSessionId, current.name, target.name)
        return true
    }

    fun startNewTurn(reason: String = "new_turn"): TurnHandle {
        cancelCurrentTurn("superseded_by_$reason")
        val turnId = UUID.randomUUID().toString().substring(0, 8)
        val turnJob = SupervisorJob(sessionJob)
        val turnScope = CoroutineScope(
            turnJob + sessionScope.coroutineContext.minusKey(Job) + CoroutineName("turn-$wsSessionId-$turnId"),
        )
        val handle = TurnHandle(
            turnId = turnId,
            turnJob = turnJob,
            turnScope = turnScope,
            metrics = TurnMetrics(turnId = turnId),
        )
        activeTurnRef.set(handle)
        return handle
    }

    fun cancelCurrentTurn(reason: String): String? {
        val previous = activeTurnRef.getAndSet(null) ?: return null
        previous.cancel(reason)
        log.info("Cancelled turn={} for wsSessionId={} reason={}", previous.turnId, wsSessionId, reason)
        return previous.turnId
    }

    /**
     * 同步创建流式 ASR 帧缓冲句柄（在 listen(start) 收到瞬间立即可接收前导帧，不等上游 WebSocket 握手）
     */
    fun prepareStreamingAsr(opusDecoder: OpusStreamDecoder?): ActiveAsrHandle {
        cancelStreamingAsr()
        val handle = ActiveAsrHandle(opusDecoder = opusDecoder)
        activeAsrRef.set(handle)
        return handle
    }

    fun currentStreamingAsr(): ActiveAsrHandle? = activeAsrRef.get()

    fun detachStreamingAsr(): ActiveAsrHandle? = activeAsrRef.getAndSet(null)

    fun cancelStreamingAsr() {
        activeAsrRef.getAndSet(null)?.cancel()
    }

    fun resetUplinkAudio() {
        synchronized(uplinkAudioLock) {
            uplinkAudioFrames.clear()
            uplinkRawBuffer.reset()
            uplinkTotalBytes = 0
        }
    }

    fun appendUplinkAudioFrame(frame: ByteArray): Boolean {
        if (_state.value !is DeviceSessionState.Listening) return false
        synchronized(uplinkAudioLock) {
            if (uplinkTotalBytes + frame.size > MAX_UPLINK_AUDIO_BYTES) {
                log.warn("Uplink audio buffer limit reached for wsSessionId={}", wsSessionId)
                return false
            }
            uplinkAudioFrames.add(frame)
            uplinkRawBuffer.write(frame)
            uplinkTotalBytes += frame.size
        }
        // 同步向预创建的有界流式 ASR Channel 投递，确保握手期间前 200ms 零丢帧
        activeAsrRef.get()?.enqueueFrame(frame)
        return true
    }

    fun drainUplinkAudioFrames(): List<ByteArray> = synchronized(uplinkAudioLock) {
        val snapshot = uplinkAudioFrames.toList()
        uplinkAudioFrames.clear()
        uplinkRawBuffer.reset()
        uplinkTotalBytes = 0
        snapshot
    }

    /** 分配并注册一个 MCP JSON-RPC 2.0 挂起请求 */
    fun registerMcpRpcRequest(): Pair<Int, CompletableDeferred<JsonNode>> {
        val id = mcpRpcIdCounter.getAndIncrement()
        val deferred = CompletableDeferred<JsonNode>()
        pendingMcpRpc[id.toString()] = deferred
        return id to deferred
    }

    /** 收到端侧 MCP JSON-RPC 2.0 响应时唤醒对应挂起协程 */
    fun completeMcpRpcResponse(id: String, payload: JsonNode): Boolean {
        val deferred = pendingMcpRpc.remove(id) ?: return false
        return deferred.complete(payload)
    }

    fun removeMcpRpcRequest(id: String) {
        pendingMcpRpc.remove(id)?.cancel()
    }

    fun markIdempotencyExecuted(key: String): Boolean = executedIdempotencyKeys.add(key)

    fun isIdempotencyExecuted(key: String): Boolean = executedIdempotencyKeys.contains(key)

    suspend inline fun withSendLock(crossinline block: suspend () -> Unit) {
        sendMutex.withLock { block() }
    }

    fun close() {
        cancelStreamingAsr()
        cancelCurrentTurn("ws_closed")
        resetUplinkAudio()
        pendingMcpRpc.values.forEach { it.cancel(CancellationException("WebSocket closed")) }
        pendingMcpRpc.clear()
        sessionScope.cancel(CancellationException("WebSocket session closed"))
    }

    class ActiveAsrHandle(
        val opusDecoder: OpusStreamDecoder?,
    ) {
        private val frameChannel = Channel<ByteArray>(capacity = 256)
        private val sessionDeferred = CompletableDeferred<StreamingAsrSession>()
        private val sessionRef = AtomicReference<StreamingAsrSession?>(null)

        @Volatile
        var feederJob: Job? = null

        @Volatile
        var watchdogJob: Job? = null

        fun enqueueFrame(frame: ByteArray): Boolean = frameChannel.trySend(frame).isSuccess

        fun channel(): Channel<ByteArray> = frameChannel

        fun completeSession(session: StreamingAsrSession) {
            sessionRef.set(session)
            sessionDeferred.complete(session)
        }

        fun failSession(cause: Throwable) {
            sessionDeferred.completeExceptionally(cause)
        }

        suspend fun awaitSession(): StreamingAsrSession = sessionDeferred.await()

        suspend fun closeFramesAndJoinFeeder() {
            watchdogJob?.cancel()
            frameChannel.close()
            feederJob?.join()
        }

        fun cancel() {
            watchdogJob?.cancel()
            frameChannel.cancel(CancellationException("ASR session cancelled"))
            feederJob?.cancel()
            sessionRef.getAndSet(null)?.let { runCatching { it.cancel() } }
            sessionDeferred.cancel(CancellationException("ASR session cancelled"))
        }
    }

    class TurnHandle(
        val turnId: String,
        val turnJob: Job,
        val turnScope: CoroutineScope,
        val metrics: TurnMetrics,
    ) {
        private val registeredChannels = ConcurrentHashMap.newKeySet<Channel<*>>()

        fun <T> registerChannel(channel: Channel<T>): Channel<T> {
            registeredChannels.add(channel)
            return channel
        }

        fun cancel(reason: String) {
            val cause = CancellationException("Turn $turnId cancelled: $reason")
            registeredChannels.forEach { ch -> ch.cancel(cause) }
            registeredChannels.clear()
            turnJob.cancel(cause)
        }
    }
}
