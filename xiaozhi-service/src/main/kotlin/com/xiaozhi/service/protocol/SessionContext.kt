package com.xiaozhi.service.protocol

import kotlinx.coroutines.CancellationException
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
import java.util.concurrent.atomic.AtomicReference

/**
 * 单路 WebSocket 连接上下文：
 * - 持有显式状态机 StateFlow<DeviceSessionState>
 * - 为每一轮 AI 对话绑定独立子作用域 turnJob = SupervisorJob(sessionJob)，支持 100ms 级打断清理
 * - 维护 MCP 副作用工具的二次确认态与幂等执行记录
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
    var audioParams: AudioParams = initialAudioParams

    /** 确保单路连接上 WebSocket 发送严格有序且无并发冲突 */
    val sendMutex: Mutex = Mutex()

    private val activeTurnRef = AtomicReference<TurnHandle?>(null)
    private val executedIdempotencyKeys = ConcurrentHashMap.newKeySet<String>()
    private val uplinkAudioLock = Any()
    private val uplinkAudioFrames = mutableListOf<ByteArray>()
    private val uplinkRawBuffer = ByteArrayOutputStream()
    private var uplinkTotalBytes = 0

    companion object {
        private const val MAX_UPLINK_AUDIO_BYTES = 5 * 1024 * 1024
    }

    /**
     * 显式状态机流转校验并更新状态
     */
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

    /**
     * 开始一轮新的 AI 对话，自动取消并清理上一轮残留的协程树与 Channel
     */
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

    /**
     * 100ms 级打断清理：立即取消当前轮次的 SupervisorJob 并关闭所有关联有界 Channel
     */
    fun cancelCurrentTurn(reason: String): String? {
        val previous = activeTurnRef.getAndSet(null) ?: return null
        previous.cancel(reason)
        log.info("Cancelled turn={} for wsSessionId={} reason={}", previous.turnId, wsSessionId, reason)
        return previous.turnId
    }

    /**
     * 清空并开始上行收音缓冲
     */
    fun resetUplinkAudio() {
        synchronized(uplinkAudioLock) {
            uplinkAudioFrames.clear()
            uplinkRawBuffer.reset()
            uplinkTotalBytes = 0
        }
    }

    /**
     * 仅在 LISTENING 状态下接收上行二进制帧（支持 Opus 分帧与 PCM 流式拼接）
     */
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
            return true
        }
    }

    fun drainUplinkAudioFrames(): List<ByteArray> = synchronized(uplinkAudioLock) {
        val snapshot = uplinkAudioFrames.toList()
        uplinkAudioFrames.clear()
        uplinkRawBuffer.reset()
        uplinkTotalBytes = 0
        snapshot
    }

    fun drainUplinkRawBytes(): ByteArray = synchronized(uplinkAudioLock) {
        val snapshot = uplinkRawBuffer.toByteArray()
        uplinkAudioFrames.clear()
        uplinkRawBuffer.reset()
        uplinkTotalBytes = 0
        snapshot
    }

    /**
     * 幂等记录已确认执行过的副作用 MCP 操作，防止重复语音触发
     */
    fun markIdempotencyExecuted(key: String): Boolean = executedIdempotencyKeys.add(key)

    fun isIdempotencyExecuted(key: String): Boolean = executedIdempotencyKeys.contains(key)

    /**
     * 线程安全发送包装（基于协程 Mutex，无阻塞锁）
     */
    suspend inline fun withSendLock(crossinline block: suspend () -> Unit) {
        sendMutex.withLock { block() }
    }

    fun close() {
        cancelCurrentTurn("ws_closed")
        resetUplinkAudio()
        sessionScope.cancel(CancellationException("WebSocket session closed"))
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
            registeredChannels.forEach { ch ->
                ch.cancel(cause)
            }
            registeredChannels.clear()
            turnJob.cancel(cause)
        }
    }
}
