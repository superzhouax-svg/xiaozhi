package com.xiaozhi.service.ai.tts

import com.fasterxml.jackson.databind.ObjectMapper
import com.xiaozhi.common.config.XiaozhiProperties
import com.xiaozhi.common.exception.BusinessException
import com.xiaozhi.common.exception.ErrorCode
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.channels.ProducerScope
import kotlinx.coroutines.channels.awaitClose
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.callbackFlow
import kotlinx.coroutines.flow.emptyFlow
import kotlinx.coroutines.future.await
import kotlinx.coroutines.withTimeout
import org.slf4j.LoggerFactory
import org.springframework.context.annotation.Primary
import org.springframework.stereotype.Service
import java.io.ByteArrayOutputStream
import java.net.URI
import java.net.http.HttpClient
import java.net.http.WebSocket
import java.nio.ByteBuffer
import java.util.UUID
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CompletionStage
import java.util.concurrent.atomic.AtomicReference

/**
 * 阿里云百炼（DashScope）CosyVoice 全非阻塞协程流式语音合成客户端
 * 复用全局单例 HttpClient 连接池；协程取消（abort / 新唤醒）时立即 abort 上游连接，实现 100ms 级打断清理。
 */
@Primary
@Service
class DashScopeCosyVoiceTtsProvider(
    private val dashScopeHttpClient: HttpClient,
    private val objectMapper: ObjectMapper,
    private val properties: XiaozhiProperties,
    private val stubTtsProvider: StubTtsProvider,
) : TtsProvider {

    private val log = LoggerFactory.getLogger(javaClass)

    override fun synthesizeFlow(
        text: String,
        voice: String,
        format: String,
        sampleRate: Int,
    ): Flow<ByteArray> {
        val cleaned = text.trim()
        if (cleaned.isEmpty()) return emptyFlow()

        val apiKey = properties.ai.dashscope.apiKey
        if (apiKey.isBlank()) {
            log.debug("DASHSCOPE_API_KEY is blank; falling back to StubTtsProvider")
            return stubTtsProvider.synthesizeFlow(cleaned, voice, format, sampleRate)
        }

        return callbackFlow {
            val taskId = UUID.randomUUID().toString()
            val timeoutMillis = properties.ai.dashscope.timeoutSeconds * 1000L
            val ttsConfig = properties.ai.tts
            val startedFuture = CompletableFuture<Unit>()
            val wsRef = AtomicReference<WebSocket?>(null)
            val textBuffer = StringBuilder()
            val binaryBuffer = ByteArrayOutputStream()

            val listener = object : WebSocket.Listener {
                override fun onText(webSocket: WebSocket, data: CharSequence, last: Boolean): CompletionStage<*> {
                    textBuffer.append(data)
                    if (last) {
                        val raw = textBuffer.toString()
                        textBuffer.setLength(0)
                        handleTextEvent(raw, startedFuture, this@callbackFlow, webSocket)
                    }
                    webSocket.request(1)
                    return CompletableFuture.completedFuture(null)
                }

                override fun onBinary(webSocket: WebSocket, data: ByteBuffer, last: Boolean): CompletionStage<*> {
                    val bytes = ByteArray(data.remaining())
                    data.get(bytes)
                    if (last && binaryBuffer.size() == 0) {
                        if (bytes.isNotEmpty()) {
                            trySend(bytes)
                        }
                    } else {
                        binaryBuffer.write(bytes)
                        if (last) {
                            val combined = binaryBuffer.toByteArray()
                            binaryBuffer.reset()
                            if (combined.isNotEmpty()) {
                                trySend(combined)
                            }
                        }
                    }
                    webSocket.request(1)
                    return CompletableFuture.completedFuture(null)
                }

                override fun onError(webSocket: WebSocket, error: Throwable) {
                    log.error("DashScope TTS WebSocket error: taskId={}", taskId, error)
                    startedFuture.completeExceptionally(error)
                    close(BusinessException(ErrorCode.AI_PROVIDER_ERROR, "百炼 CosyVoice 连接异常", error))
                }

                override fun onClose(webSocket: WebSocket, statusCode: Int, reason: String): CompletionStage<*> {
                    close()
                    return CompletableFuture.completedFuture(null)
                }
            }

            try {
                withTimeout(timeoutMillis) {
                    val ws = dashScopeHttpClient.newWebSocketBuilder()
                        .header("Authorization", "Bearer $apiKey")
                        .buildAsync(URI.create(properties.ai.dashscope.wsInferenceUrl), listener)
                        .await()
                    wsRef.set(ws)

                    val effectiveVoice = voice.ifBlank { ttsConfig.defaultVoice }
                    val effectiveFormat = format.lowercase().ifBlank { "pcm" }
                    val commonParams = mapOf(
                        "text_type" to "PlainText",
                        "voice" to effectiveVoice,
                        "format" to effectiveFormat,
                        "sample_rate" to sampleRate,
                        "volume" to ttsConfig.volume,
                        "rate" to ttsConfig.rate,
                        "pitch" to ttsConfig.pitch,
                    )

                    val runTask = mapOf(
                        "header" to mapOf(
                            "action" to "run-task",
                            "task_id" to taskId,
                            "streaming" to "duplex",
                        ),
                        "payload" to mapOf(
                            "task_group" to "audio",
                            "task" to "tts",
                            "function" to "SpeechSynthesizer",
                            "model" to ttsConfig.model,
                            "input" to emptyMap<String, Any>(),
                            "parameters" to commonParams,
                        ),
                    )
                    ws.sendText(objectMapper.writeValueAsString(runTask), true).await()
                    startedFuture.await()

                    val continueTask = mapOf(
                        "header" to mapOf(
                            "action" to "continue-task",
                            "task_id" to taskId,
                            "streaming" to "duplex",
                        ),
                        "payload" to mapOf(
                            "task_group" to "audio",
                            "task" to "tts",
                            "function" to "SpeechSynthesizer",
                            "model" to ttsConfig.model,
                            "input" to mapOf("text" to cleaned),
                            "parameters" to commonParams,
                        ),
                    )
                    ws.sendText(objectMapper.writeValueAsString(continueTask), true).await()

                    val finishTask = mapOf(
                        "header" to mapOf(
                            "action" to "finish-task",
                            "task_id" to taskId,
                            "streaming" to "duplex",
                        ),
                        "payload" to mapOf("input" to emptyMap<String, Any>()),
                    )
                    ws.sendText(objectMapper.writeValueAsString(finishTask), true).await()
                }
            } catch (ex: CancellationException) {
                wsRef.getAndSet(null)?.abort()
                throw ex
            } catch (ex: Exception) {
                wsRef.getAndSet(null)?.abort()
                close(BusinessException(ErrorCode.AI_PROVIDER_ERROR, "阿里云百炼 CosyVoice 合成失败", ex))
            }

            awaitClose {
                wsRef.getAndSet(null)?.abort()
            }
        }
    }

    private fun handleTextEvent(
        rawJson: String,
        startedFuture: CompletableFuture<Unit>,
        scope: ProducerScope<ByteArray>,
        webSocket: WebSocket,
    ) {
        val root = try {
            objectMapper.readTree(rawJson)
        } catch (ex: Exception) {
            log.warn("Failed to parse DashScope TTS event: {}", rawJson)
            return
        }

        val header = root.path("header")
        when (header.path("event").asText()) {
            "task-started" -> startedFuture.complete(Unit)

            "task-finished" -> {
                scope.close()
                runCatching { webSocket.sendClose(WebSocket.NORMAL_CLOSURE, "done") }
            }

            "task-failed" -> {
                val code = header.path("error_code").asText("UNKNOWN")
                val msg = header.path("error_message").asText("TTS task failed")
                val err = BusinessException(ErrorCode.AI_PROVIDER_ERROR, "百炼 CosyVoice 合成错误 [$code]: $msg")
                startedFuture.completeExceptionally(err)
                scope.close(err)
                runCatching { webSocket.abort() }
            }
        }
    }
}
