package com.xiaozhi.service.ai.audio

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import kotlin.math.PI
import kotlin.math.sin

class OpusAudioCodecTest {

    @Test
    fun `encodes 16kHz mono PCM chunks into 60ms bare Opus frames and decodes back to PCM`() {
        val encoder = OpusStreamEncoder()
        val decoder = OpusStreamDecoder()

        // 生成 180ms（3 帧 = 2880 采样点）440Hz 正弦波 16-bit LE PCM
        val totalSamples = OpusAudioDefaults.SAMPLES_PER_FRAME * 3
        val sineShorts = ShortArray(totalSamples) { i ->
            (sin(2.0 * PI * 440.0 * i / OpusAudioDefaults.SAMPLE_RATE) * 12000).toInt().toShort()
        }
        val fullPcm = shortsToPcmBytes(sineShorts, totalSamples)

        // 模拟不规则长度分片喂入（1000 字节每片）
        val opusFrames = mutableListOf<ByteArray>()
        var offset = 0
        while (offset < fullPcm.size) {
            val end = minOf(offset + 1000, fullPcm.size)
            opusFrames.addAll(encoder.encodePcmChunk(fullPcm.copyOfRange(offset, end)))
            offset = end
        }
        encoder.flush()?.let { opusFrames.add(it) }

        assertEquals(3, opusFrames.size)
        opusFrames.forEach { frame ->
            assertTrue(frame.isNotEmpty() && frame.size < OpusAudioDefaults.PCM_BYTES_PER_FRAME)
        }

        val decodedPcm = decoder.decodeOpusFrames(opusFrames)
        assertEquals(totalSamples * 2, decodedPcm.size)
    }

    @Test
    fun `flush pads short tail PCM cleanly into final 60ms Opus frame`() {
        val encoder = OpusStreamEncoder()
        val shortPcm = ByteArray(500) { 1 }
        assertTrue(encoder.encodePcmChunk(shortPcm).isEmpty())

        val tailFrame = encoder.flush()
        assertNotNull(tailFrame)
        assertTrue(tailFrame!!.isNotEmpty())
    }
}
