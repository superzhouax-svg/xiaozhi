package com.xiaozhi.service.ai.tts

import kotlinx.coroutines.channels.ReceiveChannel
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.emitAll
import kotlinx.coroutines.flow.flow

/**
 * 非阻塞协程流式语音合成（TTS）抽象接口
 * 统一输出 16kHz 16-bit Mono PCM 流；支持单轮对话复用单条双向流连续合成多句文本。
 */
interface TtsProvider {
    fun synthesizeFlow(
        text: String,
        voice: String,
        format: String = "pcm",
        sampleRate: Int = 16000,
    ): Flow<ByteArray>

    /**
     * 双向流模式：从有界 sentenceChannel 持续接收分句并在单条连接上连续合成音频流，避免句间重复建连。
     */
    fun synthesizeSentencesFlow(
        sentences: ReceiveChannel<String>,
        voice: String,
        format: String = "pcm",
        sampleRate: Int = 16000,
        onSentenceDispatched: suspend (String) -> Unit = {},
    ): Flow<ByteArray> = flow {
        for (sentence in sentences) {
            val cleaned = sentence.trim()
            if (cleaned.isEmpty()) continue
            onSentenceDispatched(cleaned)
            emitAll(synthesizeFlow(cleaned, voice, format, sampleRate))
        }
    }
}
