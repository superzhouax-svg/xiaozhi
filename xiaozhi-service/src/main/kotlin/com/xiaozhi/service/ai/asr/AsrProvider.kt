package com.xiaozhi.service.ai.asr

/**
 * 实时流式语音识别会话：
 * 在端侧 listen(start) 时立即建连，边收音频帧边推送，listen(stop) 时仅发 finish-task，大幅压低 t1 - t0 延迟。
 */
interface StreamingAsrSession {
    /** 实时推送一段 16kHz 16-bit Mono PCM 音频分片 */
    suspend fun sendPcmChunk(pcmBytes: ByteArray)

    /** 通知服务端音频输入结束并挂起等待最终识别文本 */
    suspend fun finishAndAwaitTranscript(): String

    /** 立即中止上游识别连接（用于 abort / 断开连接清理） */
    fun cancel()
}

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

    /**
     * 打开一条实时流式 ASR 会话；当 mode=auto 检测到完整句子结束时可回调 onAutoSentenceEnd。
     */
    suspend fun openStreamingSession(
        sampleRate: Int = 16000,
        language: String = "zh",
        onAutoSentenceEnd: ((String) -> Unit)? = null,
    ): StreamingAsrSession
}
