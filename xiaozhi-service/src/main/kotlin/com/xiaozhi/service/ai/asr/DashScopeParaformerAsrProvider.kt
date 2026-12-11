package com.xiaozhi.service.ai.asr

import com.fasterxml.jackson.databind.ObjectMapper
import com.xiaozhi.common.config.XiaozhiProperties
import com.xiaozhi.common.exception.BusinessException
import com.xiaozhi.common.exception.ErrorCode
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.future.await
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withTimeout
import org.slf4j.LoggerFactory
import org.springframework.context.annotation.Primary
import org.springframework.stereotype.Service
import java.net.URI
import java.net.http.HttpClient
import java.net.http.WebSocket
import java.nio.ByteBuffer
import java.util.UUID
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CompletionStage
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicReference

/**
 * 阿里云百炼（DashScope）Paraformer 实时语音识别全非阻塞协程客户端
 * 支持“边说边识别”流式会话：listen(start) 立即建连，实时推送 PCM 音频分片，listen(stop) 仅发 finish-task。
 */
@Primary
@Service
class DashScopeParaformerAsrProvider(
    private val dashScopeHttpClient: HttpClient,
    private val objectMapper: ObjectMapper,
    private val properties: XiaozhiProperties,
    private val stubAsrProvider: StubAsrProvider,
) : AsrProvider {

    private val log = LoggerFactory.getLogger(javaClass)

    companion object {
        private const val AUDIO_CHUNK_BYTES = 3200 // 16kHz 16-bit mono PCM 约 100ms
    }

    override suspend fun transcribe(
        audioBytes: ByteArray,
        format: String,
        sampleRate: Int,
        language: String,
    ): String {
        if (audioBytes.isEmpty()) return ""

        val session = openStreamingSession(sampleRate = sampleRate, language = language)
        return try {
            var offset = 0
            while (offset < audioBytes.size) {
                val len = minOf(AUDIO_CHUNK_BYTES, audioBytes.size - offset)
                session.sendPcmChunk(audioBytes.copyOfRange(offset, offset + len))
                offset += len
            }
            session.finishAndAwaitTranscript()
        } catch (ex: CancellationException) {
            session.cancel()
            throw ex
        }
    }

    override suspend fun openStreamingSession(
        sampleRate: Int,
        language: String,
        onAutoSentenceEnd: ((String) -> Unit)?,
    ): StreamingAsrSession {
        val apiKey = properties.ai.dashscope.apiKey
        if (apiKey.isBlank()) {
            log.debug("DASHSCOPE_API_KEY is blank; falling back to StubAsrProvider streaming session")
            return stubAsrProvider.openStreamingSession(sampleRate, language, onAutoSentenceEnd)
        }

        val taskId = UUID.randomUUID().toString()
        val timeoutMillis = properties.ai.dashscope.timeoutSeconds * 1000L
        val startedFuture = CompletableFuture<Unit>()
        val finishedFuture = CompletableFuture<String>()
        val finalSentences = mutableListOf<String>()
        val autoNotified = AtomicBoolean(false)
        val latestPartial = AtomicReference("")
        val textBuffer = StringBuilder()

        val listener = object : WebSocket.Listener {
            override fun onText(webSocket: WebSocket, data: CharSequence, last: Boolean): CompletionStage<*> {
                textBuffer.append(data)
                if (last) {
                    val raw = textBuffer.toString()
                    textBuffer.setLength(0)
                    handleEvent(
                        rawJson = raw,
                        startedFuture = startedFuture,
                        finishedFuture = finishedFuture,
                        finalSentences = finalSentences,
                        onPartial = { partial -> latestPartial.set(partial) },
                        onSentenceEnd = { sentence ->
                            if (onAutoSentenceEnd != null && autoNotified.compareAndSet(false, true)) {
                                onAutoSentenceEnd(sentence)
                            }
                        },
                    )
                }
                webSocket.request(1)
                return CompletableFuture.completedFuture(null)
            }

            override fun onError(webSocket: WebSocket, error: Throwable) {
                log.error("DashScope ASR WebSocket error: taskId={}", taskId, error)
                startedFuture.completeExceptionally(error)
                finishedFuture.completeExceptionally(error)
            }

            override fun onClose(webSocket: WebSocket, statusCode: Int, reason: String): CompletionStage<*> {
                if (!finishedFuture.isDone) {
                    finishedFuture.complete(buildTranscript(finalSentences, latestPartial.get()))
                }
                return CompletableFuture.completedFuture(null)
            }
        }

        val ws = try {
            withTimeout(timeoutMillis) {
                val socket = dashScopeHttpClient.newWebSocketBuilder()
                    .header("Authorization", "Bearer $apiKey")
                    .buildAsync(URI.create(properties.ai.dashscope.wsInferenceUrl), listener)
                    .await()

                val runTaskPayload = mapOf(
                    "header" to mapOf(
                        "action" to "run-task",
                        "task_id" to taskId,
                        "streaming" to "duplex",
                    ),
                    "payload" to mapOf(
                        "task_group" to "audio",
                        "task" to "asr",
                        "function" to "recognition",
                        "model" to properties.ai.asr.defaultModel,
                        "parameters" to mapOf(
                            "format" to "pcm",
                            "sample_rate" to sampleRate,
                            "language_hints" to listOf(language, "en").distinct(),
                        ),
                        "input" to emptyMap<String, Any>(),
                    ),
                )
                socket.sendText(objectMapper.writeValueAsString(runTaskPayload), true).await()
                startedFuture.await()
                socket
            }
        } catch (ex: CancellationException) {
            throw ex
        } catch (ex: BusinessException) {
            throw ex
        } catch (ex: Exception) {
            throw BusinessException(ErrorCode.AI_PROVIDER_ERROR, "连接阿里云百炼流式 ASR 服务失败", ex)
        }

        return object : StreamingAsrSession {
            private val sendMutex = Mutex()
            private val closed = AtomicBoolean(false)

            override suspend fun sendPcmChunk(pcmBytes: ByteArray) {
                if (pcmBytes.isEmpty() || closed.get()) return
                sendMutex.withLock {
                    if (closed.get()) return@withLock
                    var offset = 0
                    while (offset < pcmBytes.size) {
                        val len = minOf(AUDIO_CHUNK_BYTES, pcmBytes.size - offset)
                        ws.sendBinary(ByteBuffer.wrap(pcmBytes, offset, len), true).await()
                        offset += len
                    }
                }
            }

            override suspend fun finishAndAwaitTranscript(): String {
                if (!closed.compareAndSet(false, true)) {
                    return buildTranscript(finalSentences, latestPartial.get())
                }
                return try {
                    withTimeout(timeoutMillis) {
                        sendMutex.withLock {
                            val finishTaskPayload = mapOf(
                                "header" to mapOf(
                                    "action" to "finish-task",
                                    "task_id" to taskId,
                                    "streaming" to "duplex",
                                ),
                                "payload" to mapOf("input" to emptyMap<String, Any>()),
                            )
                            ws.sendText(objectMapper.writeValueAsString(finishTaskPayload), true).await()
                        }
                        val result = finishedFuture.await()
                        result.ifBlank { buildTranscript(finalSentences, latestPartial.get()) }
                    }
                } catch (ex: CancellationException) {
                    ws.abort()
                    throw ex
                } catch (ex: BusinessException) {
                    throw ex
                } catch (ex: Exception) {
                    throw BusinessException(ErrorCode.AI_PROVIDER_ERROR, "阿里云百炼 ASR 语音识别失败", ex)
                } finally {
                    runCatching { ws.sendClose(WebSocket.NORMAL_CLOSURE, "done") }
                }
            }

            override fun cancel() {
                if (closed.compareAndSet(false, true)) {
                    runCatching { ws.abort() }
                }
            }
        }
    }

    internal fun handleEvent(
        rawJson: String,
        startedFuture: CompletableFuture<Unit>,
        finishedFuture: CompletableFuture<String>,
        finalSentences: MutableList<String>,
        onPartial: (String) -> Unit,
        onSentenceEnd: ((String) -> Unit)? = null,
    ) {
        val root = try {
            objectMapper.readTree(rawJson)
        } catch (ex: Exception) {
            log.warn("Failed to parse DashScope ASR event: {}", rawJson)
            return
        }

        val header = root.path("header")
        when (header.path("event").asText()) {
            "task-started" -> startedFuture.complete(Unit)

            "result-generated" -> {
                val sentence = root.path("payload").path("output").path("sentence")
                if (sentence.path("heartbeat").asBoolean(false)) return
                val text = sentence.path("text").asText("").trim()
                if (text.isNotEmpty()) {
                    if (sentence.path("sentence_end").asBoolean(false)) {
                        synchronized(finalSentences) { finalSentences.add(text) }
                        onPartial("")
                        onSentenceEnd?.invoke(text)
                    } else {
                        onPartial(text)
                    }
                }
            }

            "task-finished" -> {
                val transcript = synchronized(finalSentences) { finalSentences.joinToString(separator = "") }
                finishedFuture.complete(transcript)
            }

            "task-failed" -> {
                val code = header.path("error_code").asText("UNKNOWN")
                val msg = header.path("error_message").asText("ASR task failed")
                val err = BusinessException(ErrorCode.AI_PROVIDER_ERROR, "百炼 ASR 识别错误 [$code]: $msg")
                startedFuture.completeExceptionally(err)
                finishedFuture.completeExceptionally(err)
            }
        }
    }

    private fun buildTranscript(finalSentences: List<String>, latestPartial: String): String =
        buildString {
            synchronized(finalSentences) { finalSentences.forEach { append(it) } }
            if (latestPartial.isNotBlank()) append(latestPartial)
        }.trim()
}
