package com.xiaozhi.service.ai.asr

import org.slf4j.LoggerFactory
import org.springframework.stereotype.Component
import java.io.ByteArrayOutputStream

/**
 * ASR 本地联调降级占位实现（未配置 DASHSCOPE_API_KEY 时自动启用）
 */
@Component
class StubAsrProvider : AsrProvider {

    private val log = LoggerFactory.getLogger(javaClass)

    override suspend fun transcribe(audioBytes: ByteArray, format: String, sampleRate: Int, language: String): String {
        log.debug(
            "Stub ASR transcribing {} bytes (format={}, sampleRate={}, lang={})",
            audioBytes.size,
            format,
            sampleRate,
            language,
        )
        if (audioBytes.isEmpty()) return ""
        return "（模拟语音识别：收到 ${audioBytes.size} 字节 $format 音频）你好小智"
    }

    override suspend fun openStreamingSession(
        sampleRate: Int,
        language: String,
        onAutoSentenceEnd: ((String) -> Unit)?,
    ): StreamingAsrSession = object : StreamingAsrSession {
        private val buffer = ByteArrayOutputStream()

        override suspend fun sendPcmChunk(pcmBytes: ByteArray) {
            if (pcmBytes.isNotEmpty()) {
                synchronized(buffer) { buffer.write(pcmBytes) }
            }
        }

        override suspend fun finishAndAwaitTranscript(): String {
            val bytes = synchronized(buffer) { buffer.toByteArray() }
            return transcribe(bytes, "pcm", sampleRate, language)
        }

        override fun cancel() {
            synchronized(buffer) { buffer.reset() }
        }
    }
}
