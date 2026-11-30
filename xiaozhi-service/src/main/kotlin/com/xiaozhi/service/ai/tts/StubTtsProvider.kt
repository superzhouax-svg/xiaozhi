package com.xiaozhi.service.ai.tts

import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow
import org.slf4j.LoggerFactory
import org.springframework.stereotype.Component
import java.nio.charset.StandardCharsets

/**
 * TTS 本地联调降级占位实现（未配置 DASHSCOPE_API_KEY 时自动启用）
 */
@Component
class StubTtsProvider : TtsProvider {

    private val log = LoggerFactory.getLogger(javaClass)

    override fun synthesizeFlow(text: String, voice: String, format: String, sampleRate: Int): Flow<ByteArray> = flow {
        log.debug("Stub TTS synthesizing text='{}' (voice={}, format={}, sr={})", text, voice, format, sampleRate)
        // 生成合法 16-bit 静音 PCM 帧（约 180ms = 3 帧 60ms）供 Concentus 编码与 60ms 匀速发包全链路验证
        val silentPcm = ByteArray(1920 * 3)
        val tagBytes = "STUB:$voice".toByteArray(StandardCharsets.UTF_8)
        System.arraycopy(tagBytes, 0, silentPcm, 0, minOf(tagBytes.size, 32))
        var offset = 0
        while (offset < silentPcm.size) {
            val end = minOf(offset + 1920, silentPcm.size)
            emit(silentPcm.copyOfRange(offset, end))
            offset = end
        }
    }
}
