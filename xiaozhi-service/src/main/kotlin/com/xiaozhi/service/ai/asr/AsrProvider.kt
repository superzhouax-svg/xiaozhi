package com.xiaozhi.service.ai.asr

/**
 * 非阻塞协程语音识别（ASR / STT）抽象接口
 */
interface AsrProvider {
    suspend fun transcribe(
        audioBytes: ByteArray,
        format: String = "pcm",
        sampleRate: Int = 16000,
        language: String = "zh",
    ): String
}
