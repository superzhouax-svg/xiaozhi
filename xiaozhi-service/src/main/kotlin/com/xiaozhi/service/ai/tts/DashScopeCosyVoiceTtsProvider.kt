package com.xiaozhi.service.ai.tts

import com.fasterxml.jackson.databind.ObjectMapper
import com.xiaozhi.common.config.XiaozhiProperties
import com.xiaozhi.common.exception.BusinessException
import com.xiaozhi.common.exception.ErrorCode
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.channels.ProducerScope
import kotlinx.coroutines.channels.ReceiveChannel
import kotlinx.coroutines.channels.awaitClose
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.callbackFlow
import kotlinx.coroutines.flow.emptyFlow
import kotlinx.coroutines.future.await
import kotlinx.coroutines.launch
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
 * 阿里云百炼（DashScope）CosyVoice 全非阻塞协程双向流语音合成客户端：
 * - 单轮对话仅握手 1 条 WebSocket（run-task 一次 -> 连续 continue-task 发送每句 -> finish-task 一次）
 * - 消除句间重复建连延迟与断音，协程取消（abort / 新唤醒）时立即 abort 上游连接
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

        val singleChannel = Channel<String>(capacity = 1).apply {
            trySend(cleaned)
            close()
        }
        return synthesizeSentencesFlow(singleChannel, voice, format, sampleRate)
    }

    override fun synthesizeSentencesFlow(
        sentences: ReceiveChannel<String>,
        voice: String,
        format: String,
        sampleRate: Int,
        onSentenceDispatched: suspend (String) -> Unit,
    ): Flow<ByteArray> {
        val apiKey = properties.ai.dashscope.apiKey
        if (apiKey.isBlank()) {
            log.debug("DASHSCOPE_API_KEY is blank; falling back to StubTtsProvider")
            return stubTtsProvider.synthesizeSentencesFlow(sentences, voice, format, sampleRate, onSentenceDispatched)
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
                        if (bytes.isNotEmpty()) trySend(bytes)
                    } else {
                        binaryBuffer.write(bytes)
                        if (last) {
                            val combined = binaryBuffer.toByteArray()
                            binaryBuffer.reset()
                            if (combined.isNotEmpty()) trySend(combined)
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

            // 在独立子协程驱动单条双向流，避免阻塞 callbackFlow 回调线程
            val senderJob = launch {
                try {
                    var ws: WebSocket? = null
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

                    var dispatchedAny = false
                    for (rawSentence in sentences) {
                        val sentence = rawSentence.trim()
                        if (sentence.isEmpty()) continue

                        // 延迟到首句到达时建连，避免空文本浪费连接
                        if (ws == null) {
                            ws = withTimeout(timeoutMillis) {
                                val socket = dashScopeHttpClient.newWebSocketBuilder()
                                    .header("Authorization", "Bearer $apiKey")
                                    .buildAsync(URI.create(properties.ai.dashscope.wsInferenceUrl), listener)
                                    .await()
                                wsRef.set(socket)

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
                                socket.sendText(objectMapper.writeValueAsString(runTask), true).await()
                                startedFuture.await()
                                socket
                            }
                        }

                        onSentenceDispatched(sentence)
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
                                "input" to mapOf("text" to sentence),
                                "parameters" to commonParams,
                            ),
                        )
                        ws.sendText(objectMapper.writeValueAsString(continueTask), true).await()
                        dispatchedAny = true
                    }

                    if (!dispatchedAny || ws == null) {
                        close()
                        return@launch
                    }

                    val finishTask = mapOf(
                        "header" to mapOf(
                            "action" to "finish-task",
                            "task_id" to taskId,
                            "streaming" to "duplex",
                        ),
                        "payload" to mapOf("input" to emptyMap<String, Any>()),
                    )
                    ws.sendText(objectMapper.writeValueAsString(finishTask), true).await()
                } catch (ex: CancellationException) {
                    wsRef.getAndSet(null)?.abort()
                    throw ex
                } catch (ex: Exception) {
                    wsRef.getAndSet(null)?.abort()
                    close(BusinessException(ErrorCode.AI_PROVIDER_ERROR, "阿里云百炼 CosyVoice 双向流合成失败", ex))
                }
            }

            awaitClose {
                senderJob.cancel()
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
