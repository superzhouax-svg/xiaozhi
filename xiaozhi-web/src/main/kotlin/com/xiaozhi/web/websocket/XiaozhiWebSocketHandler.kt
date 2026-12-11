package com.xiaozhi.web.websocket

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.ObjectMapper
import com.xiaozhi.common.config.XiaozhiProperties
import com.xiaozhi.service.VoiceCallService
import com.xiaozhi.service.VoiceCallSink
import com.xiaozhi.service.ai.audio.OpusAudioDefaults
import com.xiaozhi.service.ai.llm.LlmToolDefinition
import com.xiaozhi.service.protocol.AudioParams
import com.xiaozhi.service.protocol.DeviceSessionState
import com.xiaozhi.service.protocol.HelloResponseFrame
import com.xiaozhi.service.protocol.LlmFrame
import com.xiaozhi.service.protocol.McpEnvelopeFrame
import com.xiaozhi.service.protocol.McpToolCall
import com.xiaozhi.service.protocol.SessionContext
import com.xiaozhi.service.protocol.SttFrame
import com.xiaozhi.service.protocol.TtsFrame
import com.xiaozhi.service.protocol.TurnMetrics
import com.xiaozhi.service.protocol.TurnMetricsFrame
import com.xiaozhi.web.security.DeviceRateLimiter
import com.xiaozhi.web.security.DeviceTokenService
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import org.slf4j.LoggerFactory
import org.springframework.stereotype.Component
import org.springframework.web.socket.BinaryMessage
import org.springframework.web.socket.CloseStatus
import org.springframework.web.socket.TextMessage
import org.springframework.web.socket.WebSocketSession
import org.springframework.web.socket.handler.AbstractWebSocketHandler
import java.net.URLDecoder
import java.nio.charset.StandardCharsets
import java.time.Instant
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap

/**
 * 表现层 / 实时语音接入层：
 * - 严格对齐 xiaozhi-esp32 端云协议（Text 帧仅传 JSON 信令，Binary 帧仅传裸 Opus 或协商 PCM）
 * - 支持同步预建有界流式 ASR 缓冲（彻底防开头 200ms 丢字）+ 60s 收音看门狗
 * - 支持双向 MCP JSON-RPC 2.0（握手拉取 ESP32 tools/list + 真实下发 tools/call）
 * - 支持可选 HMAC 设备 Token 鉴权与按设备并发/频控保护
 */
@Component
class XiaozhiWebSocketHandler(
    private val objectMapper: ObjectMapper,
    private val voiceCallService: VoiceCallService,
    private val properties: XiaozhiProperties,
    private val deviceTokenService: DeviceTokenService = DeviceTokenService(properties),
    private val rateLimiter: DeviceRateLimiter = DeviceRateLimiter(properties),
) : AbstractWebSocketHandler() {

    private val log = LoggerFactory.getLogger(javaClass)
    private val sessions = ConcurrentHashMap<String, SessionEntry>()

    companion object {
        private const val MCP_RPC_TIMEOUT_MS = 10_000L
    }

    override fun afterConnectionEstablished(session: WebSocketSession) {
        val deviceId = session.handshakeHeaders.getFirst("Device-Id")?.trim()?.uppercase()?.takeIf { it.isNotBlank() }
        val providedToken = extractBearerOrQueryToken(session)

        if (!deviceTokenService.verifyToken(providedToken, deviceId)) {
            log.warn("Rejected unauthorized WebSocket connection: sessionId={}, deviceId={}", session.id, deviceId ?: "-")
            runCatching { session.close(CloseStatus.POLICY_VIOLATION.withReason("Invalid or missing device token")) }
            return
        }

        val rateLimitKey = deviceId ?: session.remoteAddress?.hostString ?: session.id
        if (!rateLimiter.tryAcquireSession(rateLimitKey)) {
            log.warn("Rejected WebSocket connection exceeding concurrency limit: key={}", rateLimitKey)
            runCatching { session.close(CloseStatus.POLICY_VIOLATION.withReason("Too many concurrent connections")) }
            return
        }

        val defaultAudio = AudioParams(
            format = properties.ai.tts.audioFormat,
            sampleRate = properties.ai.tts.sampleRate,
            channels = OpusAudioDefaults.CHANNELS,
            frameDuration = OpusAudioDefaults.FRAME_DURATION_MS,
        )
        val ctx = SessionContext(wsSessionId = session.id, initialAudioParams = defaultAudio).apply {
            macAddress = deviceId
            deviceMcpInvoker = { toolCall -> invokeDeviceMcpTool(session, this, toolCall) }
        }

        sessions[session.id] = SessionEntry(session = session, ctx = ctx, rateLimitKey = rateLimitKey)
        log.info("Voice WebSocket connected: sessionId={}, deviceId={}, remote={}", session.id, deviceId ?: "-", session.remoteAddress)
    }

    override fun handleTextMessage(session: WebSocketSession, message: TextMessage) {
        val entry = sessions[session.id] ?: return
        val ctx = entry.ctx
        val node = try {
            objectMapper.readTree(message.payload)
        } catch (ex: Exception) {
            log.warn("Invalid WebSocket JSON from sessionId={}", session.id)
            sendFrameAsync(session, ctx, mapOf("type" to "error", "message" to "消息格式必须是合法的 JSON"))
            return
        }

        when (node.path("type").asText()) {
            "hello" -> handleHello(session, ctx, node)
            "config" -> handleConfigUpdate(session, ctx, node)
            "listen" -> handleListen(entry, node)
            "text" -> handleTextTurn(entry, node)
            "mcp" -> handleMcp(entry, node)
            "abort" -> handleAbort(session, ctx, node)
            "ping" -> sendFrameAsync(
                session,
                ctx,
                mapOf("type" to "pong", "server_time" to Instant.now().toEpochMilli()),
            )
            else -> sendFrameAsync(
                session,
                ctx,
                mapOf("type" to "error", "message" to "不支持的信令类型: ${node.path("type").asText()}"),
            )
        }
    }

    override fun handleBinaryMessage(session: WebSocketSession, message: BinaryMessage) {
        val ctx = sessions[session.id]?.ctx ?: return
        val payload = message.payload
        val bytes = ByteArray(payload.remaining())
        payload.get(bytes)
        // SessionContext.appendUplinkAudioFrame 内部同步向预创建的有界流式 ASR Channel 投递，前 200ms 零丢帧
        ctx.appendUplinkAudioFrame(bytes)
    }

    override fun afterConnectionClosed(session: WebSocketSession, status: CloseStatus) {
        val entry = sessions.remove(session.id)
        if (entry != null) {
            entry.ctx.close()
            rateLimiter.releaseSession(entry.rateLimitKey)
        }
        log.info("Voice WebSocket closed: sessionId={}, status={}", session.id, status)
    }

    fun activeSessionCount(): Int = sessions.size

    private fun handleHello(session: WebSocketSession, ctx: SessionContext, node: JsonNode) {
        node.path("mac_address").asText("").takeIf { it.isNotBlank() }?.let { ctx.macAddress = it.trim().uppercase() }
        node.path("device_id").asText("").takeIf { it.isNotBlank() }?.let { ctx.macAddress = it.trim().uppercase() }
        node.path("session_key").asText("").takeIf { it.isNotBlank() }?.let { ctx.chatSessionKey = it.trim() }
        node.path("voice").asText("").takeIf { it.isNotBlank() }?.let { ctx.voiceOverride = it.trim() }
        node.path("system_prompt").asText("").takeIf { it.isNotBlank() }?.let { ctx.systemPromptOverride = it.trim() }

        val ap = node.path("audio_params")
        val format = ap.path("format").asText("").ifBlank { ctx.audioParams.format }
        val inputFmt = ap.path("input_format").asText("").takeIf { it.isNotBlank() }
        val outputFmt = ap.path("output_format").asText("").takeIf { it.isNotBlank() }
        val sampleRate = ap.path("sample_rate").asInt(0).takeIf { it > 0 } ?: ctx.audioParams.sampleRate
        val channels = ap.path("channels").asInt(0).takeIf { it > 0 } ?: ctx.audioParams.channels
        val frameDuration = ap.path("frame_duration").asInt(0).takeIf { it > 0 } ?: ctx.audioParams.frameDuration

        ctx.audioParams = AudioParams(
            format = format,
            inputFormat = inputFmt,
            outputFormat = outputFmt,
            sampleRate = sampleRate,
            channels = channels,
            frameDuration = frameDuration,
        )

        val aiMode = if (properties.ai.dashscope.apiKey.isNotBlank()) "dashscope" else "stub"
        val response = HelloResponseFrame(
            version = node.path("version").asInt(1).coerceAtLeast(1),
            sessionId = session.id,
            aiMode = aiMode,
            audioParams = ctx.audioParams,
            serverTime = Instant.now().toEpochMilli(),
        )
        sendFrameAsync(session, ctx, response)

        // 若 ESP32 声明支持 MCP，则主动发起 JSON-RPC 2.0 tools/list 动态发现硬件能力
        if (node.path("features").path("mcp").asBoolean(false)) {
            discoverDeviceMcpTools(session, ctx)
        }
    }

    private fun discoverDeviceMcpTools(session: WebSocketSession, ctx: SessionContext) {
        ctx.sessionScope.launch {
            val (rpcId, deferred) = ctx.registerMcpRpcRequest()
            try {
                val frame = McpEnvelopeFrame(
                    sessionId = session.id,
                    payload = mapOf("jsonrpc" to "2.0", "id" to rpcId, "method" to "tools/list"),
                )
                sendJsonSuspend(session, ctx, frame)
                val rpcResp = withTimeout(MCP_RPC_TIMEOUT_MS) { deferred.await() }
                val toolsNode = rpcResp.path("result").path("tools")
                if (toolsNode.isArray) {
                    val discovered = mutableListOf<LlmToolDefinition>()
                    for (t in toolsNode) {
                        val name = t.path("name").asText("").trim()
                        if (name.isEmpty()) continue
                        val desc = t.path("description").asText("ESP32 端侧硬件工具")
                        @Suppress("UNCHECKED_CAST")
                        val schema = runCatching {
                            objectMapper.convertValue(t.path("inputSchema"), Map::class.java) as? Map<String, Any>
                        }.getOrNull() ?: mapOf("type" to "object", "properties" to emptyMap<String, Any>())
                        discovered.add(
                            LlmToolDefinition(
                                name = name,
                                description = desc,
                                parameters = schema,
                                hasSideEffect = !name.startsWith("get_") && !name.startsWith("query_"),
                            ),
                        )
                    }
                    ctx.discoveredDeviceTools = discovered
                    log.info("Discovered {} MCP hardware tools for sessionId={}: {}", discovered.size, session.id, discovered.map { it.name })
                }
            } catch (ex: Exception) {
                ctx.removeMcpRpcRequest(rpcId.toString())
                log.debug("MCP tools/list discovery skipped/timed out for sessionId={}: {}", session.id, ex.message)
            }
        }
    }

    private suspend fun invokeDeviceMcpTool(
        session: WebSocketSession,
        ctx: SessionContext,
        toolCall: McpToolCall,
    ): String {
        val (rpcId, deferred) = ctx.registerMcpRpcRequest()
        return try {
            val frame = McpEnvelopeFrame(
                sessionId = session.id,
                payload = mapOf(
                    "jsonrpc" to "2.0",
                    "id" to rpcId,
                    "method" to "tools/call",
                    "params" to mapOf(
                        "name" to toolCall.toolName,
                        "arguments" to toolCall.arguments,
                    ),
                ),
            )
            sendJsonSuspend(session, ctx, frame)
            val rpcResp = withTimeout(MCP_RPC_TIMEOUT_MS) { deferred.await() }
            if (rpcResp.has("error") && !rpcResp.path("error").isNull) {
                val errMsg = rpcResp.path("error").path("message").asText("硬件执行失败")
                "设备执行 ${toolCall.toolName} 时返回错误：$errMsg。"
            } else {
                val contentArr = rpcResp.path("result").path("content")
                val text = if (contentArr.isArray && contentArr.size() > 0) {
                    contentArr.mapNotNull { it.path("text").asText(null) }.joinToString(" ")
                } else {
                    rpcResp.path("result").asText("").ifBlank { "已完成 ${toolCall.toolName}。" }
                }
                text
            }
        } catch (ex: CancellationException) {
            ctx.removeMcpRpcRequest(rpcId.toString())
            throw ex
        } catch (ex: Exception) {
            ctx.removeMcpRpcRequest(rpcId.toString())
            log.warn("Device MCP tools/call failed for tool={}: {}", toolCall.toolName, ex.message)
            "硬件响应超时，未能完成 ${toolCall.toolName}。"
        }
    }

    private fun handleConfigUpdate(session: WebSocketSession, ctx: SessionContext, node: JsonNode) {
        node.path("voice").asText("").takeIf { it.isNotBlank() }?.let { ctx.voiceOverride = it.trim() }
        node.path("system_prompt").asText("").let { prompt ->
            ctx.systemPromptOverride = prompt.trim().takeIf { it.isNotBlank() }
        }
        sendFrameAsync(
            session,
            ctx,
            mapOf(
                "type" to "config",
                "status" to "updated",
                "voice" to (ctx.voiceOverride ?: properties.ai.tts.defaultVoice),
            ),
        )
    }

    private fun handleListen(entry: SessionEntry, node: JsonNode) {
        val session = entry.session
        val ctx = entry.ctx
        val state = node.path("state").asText()
        val mode = node.path("mode").asText("manual")

        when (state) {
            "start" -> {
                ctx.cancelStreamingAsr()
                ctx.cancelCurrentTurn("barge_in_listen_start")
                ctx.resetUplinkAudio()
                ctx.transitionTo(DeviceSessionState.Listening(mode = mode))
                sendFrameAsync(session, ctx, mapOf("type" to "listen", "state" to "started", "mode" to mode))

                val autoCallback: ((String) -> Unit)? = if (mode == "auto") {
                    { recognizedSentence ->
                        if (ctx.state.value is DeviceSessionState.Listening) {
                            ctx.cancelStreamingAsr()
                            ctx.resetUplinkAudio()
                            launchAutoRecognizedTurn(entry, recognizedSentence)
                        }
                    }
                } else {
                    null
                }

                // 同步预建有界 Channel（防前 200ms 吞字）+ 异步建连流式 ASR + 挂载 60s 收音超时看门狗
                voiceCallService.beginStreamingAsr(
                    sessionContext = ctx,
                    onAutoSentenceEnd = autoCallback,
                    onListenTimeout = {
                        sendFrameAsync(session, ctx, mapOf("type" to "listen", "state" to "timeout"))
                    },
                )
            }

            "stop" -> {
                val fallbackFrames = ctx.drainUplinkAudioFrames()
                val hasStreamingAsr = ctx.currentStreamingAsr() != null
                if (!hasStreamingAsr && fallbackFrames.isEmpty()) {
                    ctx.transitionTo(DeviceSessionState.Idle)
                    sendFrameAsync(session, ctx, mapOf("type" to "listen", "state" to "empty"))
                    return
                }
                if (!checkTurnRateLimit(entry)) {
                    ctx.cancelStreamingAsr()
                    ctx.transitionTo(DeviceSessionState.Idle)
                    return
                }
                val turn = ctx.startNewTurn("voice_listen_stop")
                val sink = createSink(session, ctx)
                turn.turnScope.launch {
                    try {
                        voiceCallService.finishStreamingVoiceTurn(ctx, turn, fallbackFrames, sink)
                    } catch (_: CancellationException) {
                        log.debug("Voice turn {} cancelled cleanly", turn.turnId)
                    } catch (ex: Exception) {
                        log.warn("Voice turn {} failed: {}", turn.turnId, ex.message)
                        sink.onError(ex.message ?: "语音通话处理失败")
                        sink.onTtsStop("", "error")
                        ctx.transitionTo(DeviceSessionState.Idle)
                    }
                }
            }

            "detect" -> {
                val wakeWord = node.path("text").asText("").trim()
                if (wakeWord.isNotEmpty()) {
                    launchTextTurn(entry, wakeWord)
                }
            }

            else -> sendFrameAsync(session, ctx, mapOf("type" to "error", "message" to "listen.state 仅支持 start/stop/detect"))
        }
    }

    private fun launchAutoRecognizedTurn(entry: SessionEntry, text: String) {
        if (!checkTurnRateLimit(entry)) return
        val session = entry.session
        val ctx = entry.ctx
        val turn = ctx.startNewTurn("auto_vad_sentence")
        turn.metrics.markT1AsrDone()
        val sink = createSink(session, ctx)
        turn.turnScope.launch {
            try {
                sink.onStt(text)
                voiceCallService.runTextToVoiceTurn(ctx, turn, text, sink)
            } catch (_: CancellationException) {
                log.debug("Auto turn {} cancelled cleanly", turn.turnId)
            } catch (ex: Exception) {
                log.warn("Auto turn {} failed: {}", turn.turnId, ex.message)
                sink.onError(ex.message ?: "自动语音通话处理失败")
                sink.onTtsStop("", "error")
                ctx.transitionTo(DeviceSessionState.Idle)
            }
        }
    }

    private fun handleTextTurn(entry: SessionEntry, node: JsonNode) {
        val content = node.path("content").asText("").trim()
        if (content.isEmpty()) {
            sendFrameAsync(entry.session, entry.ctx, mapOf("type" to "error", "message" to "text.content 不能为空"))
            return
        }
        launchTextTurn(entry, content)
    }

    private fun handleMcp(entry: SessionEntry, node: JsonNode) {
        val session = entry.session
        val ctx = entry.ctx
        val payloadNode = node.path("payload")

        // 1. 若是端侧返回的 JSON-RPC 2.0 响应（携带 id 与 result/error），唤醒挂起的双向 MCP 协程
        if (payloadNode.isObject && payloadNode.has("id") && (payloadNode.has("result") || payloadNode.has("error"))) {
            val rpcId = payloadNode.path("id").asText()
            ctx.completeMcpRpcResponse(rpcId, payloadNode)
            return
        }

        // 2. 兼容直接测试触发 MCP 工具调用
        val toolName = node.path("tool_name").asText("").ifBlank {
            payloadNode.path("method").asText("")
        }
        if (toolName.isBlank()) {
            sendFrameAsync(session, ctx, mapOf("type" to "error", "message" to "mcp.tool_name 不能为空"))
            return
        }
        if (!checkTurnRateLimit(entry)) return

        val call = McpToolCall(
            callId = node.path("call_id").asText("").ifBlank { UUID.randomUUID().toString().substring(0, 8) },
            toolName = toolName,
            hasSideEffect = node.path("has_side_effect").asBoolean(false),
            confirmationPrompt = node.path("confirmation_prompt").asText("").takeIf { it.isNotBlank() },
        )
        val turn = ctx.startNewTurn("mcp_call")
        val sink = createSink(session, ctx)
        turn.turnScope.launch {
            try {
                voiceCallService.handleMcpToolCall(ctx, turn, call, sink)
            } catch (_: CancellationException) {
                log.debug("MCP turn {} cancelled cleanly", turn.turnId)
            } catch (ex: Exception) {
                log.warn("MCP turn {} failed: {}", turn.turnId, ex.message)
                sink.onError(ex.message ?: "MCP 工具调用失败")
                sink.onTtsStop("", "error")
                ctx.transitionTo(DeviceSessionState.Idle)
            }
        }
    }

    private fun handleAbort(session: WebSocketSession, ctx: SessionContext, node: JsonNode) {
        val reason = node.path("reason").asText("user_abort")
        ctx.cancelStreamingAsr()
        val cancelledTurnId = ctx.cancelCurrentTurn(reason)
        ctx.resetUplinkAudio()
        ctx.transitionTo(DeviceSessionState.Aborted(cancelledTurnId, reason))
        ctx.transitionTo(DeviceSessionState.Idle)
        sendFrameAsync(session, ctx, TtsFrame(state = "stop", reason = "aborted"))
    }

    private fun launchTextTurn(entry: SessionEntry, content: String) {
        if (!checkTurnRateLimit(entry)) return
        val session = entry.session
        val ctx = entry.ctx
        val turn = ctx.startNewTurn("text")
        val sink = createSink(session, ctx)
        turn.turnScope.launch {
            try {
                voiceCallService.runTextToVoiceTurn(ctx, turn, content, sink)
            } catch (_: CancellationException) {
                log.debug("Text turn {} cancelled cleanly", turn.turnId)
            } catch (ex: Exception) {
                log.warn("Text turn {} failed: {}", turn.turnId, ex.message)
                sink.onError(ex.message ?: "文本转语音回复失败")
                sink.onTtsStop("", "error")
                ctx.transitionTo(DeviceSessionState.Idle)
            }
        }
    }

    private fun checkTurnRateLimit(entry: SessionEntry): Boolean {
        val allowed = rateLimiter.tryConsumeTurn(entry.rateLimitKey)
        if (!allowed) {
            log.warn("Turn rate limit exceeded for key={}", entry.rateLimitKey)
            sendFrameAsync(entry.session, entry.ctx, mapOf("type" to "error", "message" to "对话请求过于频繁，请稍后再试"))
        }
        return allowed
    }

    private fun extractBearerOrQueryToken(session: WebSocketSession): String? {
        val authHeader = session.handshakeHeaders.getFirst("Authorization")
        if (!authHeader.isNullOrBlank() && authHeader.startsWith("Bearer ", ignoreCase = true)) {
            return authHeader.substring(7).trim()
        }
        val query = session.uri?.rawQuery ?: return null
        return query.split("&")
            .mapNotNull { pair ->
                val idx = pair.indexOf('=')
                if (idx <= 0) null
                else pair.substring(0, idx) to URLDecoder.decode(pair.substring(idx + 1), StandardCharsets.UTF_8)
            }
            .firstOrNull { it.first == "token" }
            ?.second
    }

    private fun createSink(session: WebSocketSession, ctx: SessionContext): VoiceCallSink =
        object : VoiceCallSink {
            override suspend fun onStt(text: String) = sendJsonSuspend(session, ctx, SttFrame(text = text))

            override suspend fun onLlmDelta(delta: String, emotion: String?) =
                sendJsonSuspend(
                    session,
                    ctx,
                    LlmFrame(
                        delta = delta.takeIf { it.isNotEmpty() },
                        text = delta.takeIf { it.isNotEmpty() },
                        emotion = emotion,
                    ),
                )

            override suspend fun onTtsStart(voice: String, format: String, sampleRate: Int) =
                sendJsonSuspend(
                    session,
                    ctx,
                    TtsFrame(state = "start", voice = voice, format = format, sampleRate = sampleRate),
                )

            override suspend fun onTtsSentenceStart(sentence: String) =
                sendJsonSuspend(session, ctx, TtsFrame(state = "sentence_start", text = sentence))

            override suspend fun onAudioFrame(frame: ByteArray) = sendBinarySuspend(session, ctx, frame)

            override suspend fun onTtsStop(fullText: String, reason: String?) =
                sendJsonSuspend(session, ctx, TtsFrame(state = "stop", text = fullText.ifBlank { null }, reason = reason))

            override suspend fun onMetrics(metrics: TurnMetrics) =
                sendJsonSuspend(
                    session,
                    ctx,
                    TurnMetricsFrame(
                        turnId = metrics.turnId,
                        asrMs = metrics.asrMs(),
                        llmTtftMs = metrics.llmTtftMs(),
                        ttsEncodeMs = metrics.ttsFirstFrameMs(),
                        ttfaMs = metrics.totalTtfaMs(),
                    ),
                )

            override suspend fun onError(message: String) =
                sendJsonSuspend(session, ctx, mapOf("type" to "error", "message" to message))
        }

    private fun sendFrameAsync(session: WebSocketSession, ctx: SessionContext, payload: Any) {
        ctx.sessionScope.launch {
            sendJsonSuspend(session, ctx, payload)
        }
    }

    private suspend fun sendJsonSuspend(session: WebSocketSession, ctx: SessionContext, payload: Any) {
        val json = objectMapper.writeValueAsString(payload)
        ctx.withSendLock {
            if (session.isOpen) {
                withContext(Dispatchers.IO) {
                    session.sendMessage(TextMessage(json))
                }
            }
        }
    }

    private suspend fun sendBinarySuspend(session: WebSocketSession, ctx: SessionContext, data: ByteArray) {
        ctx.withSendLock {
            if (session.isOpen) {
                withContext(Dispatchers.IO) {
                    session.sendMessage(BinaryMessage(data))
                }
            }
        }
    }

    private data class SessionEntry(
        val session: WebSocketSession,
        val ctx: SessionContext,
        val rateLimitKey: String,
    )
}
