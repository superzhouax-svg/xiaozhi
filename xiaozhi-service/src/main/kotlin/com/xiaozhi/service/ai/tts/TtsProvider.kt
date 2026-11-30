package com.xiaozhi.service.ai.tts

import kotlinx.coroutines.flow.Flow

/**
 * 非阻塞协程流式语音合成（TTS）抽象接口
 * 统一输出 16kHz 16-bit Mono PCM 流，由音频管线层通过 Concentus 编码为 60ms Opus 帧或直接切帧下发。
 */
interface TtsProvider {
    fun synthesizeFlow(
        text: String,
        voice: String,
        format: String = "pcm",
        sampleRate: Int = 16000,
    ): Flow<ByteArray>
}
