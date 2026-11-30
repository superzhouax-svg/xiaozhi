package com.xiaozhi.web.websocket

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.ObjectMapper
import com.xiaozhi.common.config.XiaozhiProperties
import com.xiaozhi.service.VoiceCallService
import com.xiaozhi.service.VoiceCallSink
import com.xiaozhi.service.ai.audio.OpusAudioDefaults
import com.xiaozhi.service.protocol.AudioParams
import com.xiaozhi.service.protocol.DeviceSessionState
import com.xiaozhi.service.protocol.HelloResponseFrame
import com.xiaozhi.service.protocol.LlmFrame
import com.xiaozhi.service.protocol.McpToolCall
import com.xiaozhi.service.protocol.SessionContext
import com.xiaozhi.service.protocol.SttFrame
import com.xiaozhi.service.protocol.TtsFrame
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import org.slf4j.LoggerFactory
import org.springframework.stereotype.Component
import org.springframework.web.socket.BinaryMessage
import org.springframework.web.socket.CloseStatus
import org.springframework.web.socket.TextMessage
import org.springframework.web.socket.WebSocketSession
import org.springframework.web.socket.handler.AbstractWebSocketHandler
import java.time.Instant
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap

/**
 * 表现层 / 实时语音接入层：
 * - 严格对齐 xiaozhi-esp32 端云 WebSocket 协议（Text 帧仅传 JSON 信令，Binary 帧仅传裸 Opus 或协商 PCM）
 * - 基于 SessionContext + 显式 DeviceSessionState 状态机 + turnJob 协程树，支持 100ms 级打断清理
 */
@Component
class XiaozhiWebSocketHandler(
    private val objectMapper: ObjectMapper,
    private val voiceCallService: VoiceCallService,
    private val properties: XiaozhiProperties,
) : AbstractWebSocketHandler() {

    private val log = LoggerFactory.getLogger(javaClass)
    private val sessions = ConcurrentHashMap<String, Pair<WebSocketSession, SessionContext>>()

    override fun afterConnectionEstablished(session: WebSocketSession) {
        val defaultAudio = AudioParams(
            format = properties.ai.tts.audioFormat,
            sampleRate = properties.ai.tts.sampleRate,
            channels = OpusAudioDefaults.CHANNELS,
            frameDuration = OpusAudioDefaults.FRAME_DURATION_MS,
        )
        val ctx = SessionContext(wsSessionId = session.id, initialAudioParams = defaultAudio)

        // 自动读取 xiaozhi-esp32 官方固件握手请求头 Device-Id
        session.handshakeHeaders.getFirst("Device-Id")
            ?.takeIf { it.isNotBlank() }
            ?.let { ctx.macAddress = it.trim().uppercase() }

        sessions[session.id] = session to ctx
        log.info(
            "Voice WebSocket connected: sessionId={}, deviceId={}, remote={}",
            session.id,
            ctx.macAddress ?: "-",
            session.remoteAddress,
        )
    }

    override fun handleTextMessage(session: WebSocketSession, message: TextMessage) {
        val (_, ctx) = sessions[session.id] ?: return
        val node = try {
            objectMapper.readTree(message.payload)
        } catch (ex: Exception) {
            log.warn("Invalid WebSocket JSON from sessionId={}", session.id)
            sendFrameAsync(session, ctx, mapOf("type" to "error", "message" to "消息格式必须是合法的 JSON"))
            return
        }

        when (node.path("type").asText()) {
            "hello" -> handleHello(session, ctx, node)
            "listen" -> handleListen(session, ctx, node)
            "text" -> handleTextTurn(session, ctx, node)
            "mcp" -> handleMcp(session, ctx, node)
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
        val (_, ctx) = sessions[session.id] ?: return
        val payload = message.payload
        val bytes = ByteArray(payload.remaining())
        payload.get(bytes)
        ctx.appendUplinkAudioFrame(bytes)
    }

    override fun afterConnectionClosed(session: WebSocketSession, status: CloseStatus) {
        sessions.remove(session.id)?.second?.close()
        log.info("Voice WebSocket closed: sessionId={}, status={}", session.id, status)
    }

    fun activeSessionCount(): Int = sessions.size

    private fun handleHello(session: WebSocketSession, ctx: SessionContext, node: JsonNode) {
        node.path("mac_address").asText("").takeIf { it.isNotBlank() }?.let { ctx.macAddress = it.trim().uppercase() }
        node.path("device_id").asText("").takeIf { it.isNotBlank() }?.let { ctx.macAddress = it.trim().uppercase() }
        node.path("session_key").asText("").takeIf { it.isNotBlank() }?.let { ctx.chatSessionKey = it.trim() }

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
    }

    private fun handleListen(session: WebSocketSession, ctx: SessionContext, node: JsonNode) {
        val state = node.path("state").asText()
        val mode = node.path("mode").asText("manual")

        when (state) {
            "start" -> {
                // 100ms 级打断清理：新一轮收音立刻取消上一轮 turnJob 与有界 Channel
                ctx.cancelCurrentTurn("barge_in_listen_start")
                ctx.resetUplinkAudio()
                ctx.transitionTo(DeviceSessionState.Listening(mode = mode))
                sendFrameAsync(session, ctx, mapOf("type" to "listen", "state" to "started", "mode" to mode))
            }

            "stop" -> {
                val uplinkFrames = ctx.drainUplinkAudioFrames()
                if (uplinkFrames.isEmpty()) {
                    ctx.transitionTo(DeviceSessionState.Idle)
                    sendFrameAsync(session, ctx, mapOf("type" to "listen", "state" to "empty"))
                    return
                }
                val turn = ctx.startNewTurn("voice_listen_stop")
                val sink = createSink(session, ctx)
                turn.turnScope.launch {
                    try {
                        voiceCallService.runVoiceTurn(ctx, turn, uplinkFrames, sink)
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
                // 官方唤醒词检测事件：支持文本唤醒后直接播报应答
                val wakeWord = node.path("text").asText("").trim()
                if (wakeWord.isNotEmpty()) {
                    launchTextTurn(session, ctx, wakeWord)
                }
            }

            else -> sendFrameAsync(session, ctx, mapOf("type" to "error", "message" to "listen.state 仅支持 start/stop/detect"))
        }
    }

    private fun handleTextTurn(session: WebSocketSession, ctx: SessionContext, node: JsonNode) {
        val content = node.path("content").asText("").trim()
        if (content.isEmpty()) {
            sendFrameAsync(session, ctx, mapOf("type" to "error", "message" to "text.content 不能为空"))
            return
        }
        launchTextTurn(session, ctx, content)
    }

    private fun handleMcp(session: WebSocketSession, ctx: SessionContext, node: JsonNode) {
        val toolName = node.path("tool_name").asText("").ifBlank {
            node.path("payload").path("method").asText("")
        }
        if (toolName.isBlank()) {
            sendFrameAsync(session, ctx, mapOf("type" to "error", "message" to "mcp.tool_name 不能为空"))
            return
        }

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
        val cancelledTurnId = ctx.cancelCurrentTurn(reason)
        ctx.resetUplinkAudio()
        ctx.transitionTo(DeviceSessionState.Aborted(cancelledTurnId, reason))
        ctx.transitionTo(DeviceSessionState.Idle)
        sendFrameAsync(session, ctx, TtsFrame(state = "stop", reason = "aborted"))
    }

    private fun launchTextTurn(session: WebSocketSession, ctx: SessionContext, content: String) {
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

    private fun createSink(session: WebSocketSession, ctx: SessionContext): VoiceCallSink =
        object : VoiceCallSink {
            override suspend fun onStt(text: String) = sendJsonSuspend(session, ctx, SttFrame(text = text))

            override suspend fun onLlmDelta(delta: String, emotion: String?) =
                sendJsonSuspend(session, ctx, LlmFrame(delta = delta, text = delta, emotion = emotion))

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
}
