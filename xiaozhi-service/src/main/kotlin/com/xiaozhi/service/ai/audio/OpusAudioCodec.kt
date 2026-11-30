package com.xiaozhi.service.ai.audio

import io.github.jaredmdobson.concentus.OpusApplication
import io.github.jaredmdobson.concentus.OpusDecoder
import io.github.jaredmdobson.concentus.OpusEncoder
import java.io.ByteArrayOutputStream
import java.nio.ByteBuffer
import java.nio.ByteOrder

/**
 * 纯 JVM Concentus Opus <-> PCM 编解码器（零 JNI 依赖，macOS/Windows/Linux 跨平台一致）
 * 默认规格对齐 xiaozhi-esp32：16kHz / 单声道 / 16-bit Little-Endian PCM / 60ms 帧（960 采样点 = 1920 字节）
 */
object OpusAudioDefaults {
    const val SAMPLE_RATE = 16000
    const val CHANNELS = 1
    const val FRAME_DURATION_MS = 60
    const val SAMPLES_PER_FRAME = SAMPLE_RATE * FRAME_DURATION_MS / 1000 // 960
    const val PCM_BYTES_PER_FRAME = SAMPLES_PER_FRAME * CHANNELS * 2 // 1920 bytes
    const val MAX_OPUS_PACKET_BYTES = 1275
}

/**
 * 有状态流式 PCM -> 裸 Opus 帧编码器（每轮对话独立实例化，严禁跨轮次并发复用）
 */
class OpusStreamEncoder(
    val sampleRate: Int = OpusAudioDefaults.SAMPLE_RATE,
    val channels: Int = OpusAudioDefaults.CHANNELS,
    val frameDurationMs: Int = OpusAudioDefaults.FRAME_DURATION_MS,
    bitrate: Int = 24_000,
) {
    val samplesPerFrame: Int = sampleRate * frameDurationMs / 1000
    val pcmBytesPerFrame: Int = samplesPerFrame * channels * 2

    private val encoder = OpusEncoder(sampleRate, channels, OpusApplication.OPUS_APPLICATION_VOIP).apply {
        this.bitrate = bitrate
    }
    private val pcmBuffer = ByteArrayOutputStream()
    private val outputScratch = ByteArray(OpusAudioDefaults.MAX_OPUS_PACKET_BYTES)

    /**
     * 喂入任意长度的 16-bit LE PCM 数据块，切分并输出完整的 60ms 裸 Opus 帧列表
     */
    fun encodePcmChunk(pcmChunk: ByteArray): List<ByteArray> {
        if (pcmChunk.isEmpty()) return emptyList()
        pcmBuffer.write(pcmChunk)

        val accumulated = pcmBuffer.toByteArray()
        if (accumulated.size < pcmBytesPerFrame) {
            return emptyList()
        }

        val frames = mutableListOf<ByteArray>()
        var offset = 0
        while (offset + pcmBytesPerFrame <= accumulated.size) {
            val shorts = pcmBytesToShorts(accumulated, offset, samplesPerFrame * channels)
            val encodedLen = encoder.encode(shorts, 0, samplesPerFrame, outputScratch, 0, outputScratch.size)
            if (encodedLen > 0) {
                frames.add(outputScratch.copyOf(encodedLen))
            }
            offset += pcmBytesPerFrame
        }

        pcmBuffer.reset()
        if (offset < accumulated.size) {
            pcmBuffer.write(accumulated, offset, accumulated.size - offset)
        }
        return frames
    }

    /**
     * 刷新尾帧：若残余 PCM 不足一帧则补零对齐 60ms 编码输出，防止尾音截断
     */
    fun flush(): ByteArray? {
        val remaining = pcmBuffer.toByteArray()
        pcmBuffer.reset()
        if (remaining.isEmpty()) return null

        val padded = ByteArray(pcmBytesPerFrame)
        System.arraycopy(remaining, 0, padded, 0, minOf(remaining.size, pcmBytesPerFrame))
        val shorts = pcmBytesToShorts(padded, 0, samplesPerFrame * channels)
        val encodedLen = encoder.encode(shorts, 0, samplesPerFrame, outputScratch, 0, outputScratch.size)
        return if (encodedLen > 0) outputScratch.copyOf(encodedLen) else null
    }
}

/**
 * 有状态流式裸 Opus 帧 -> PCM 解码器（供上行 ESP32 音频送入 ASR 使用）
 */
class OpusStreamDecoder(
    val sampleRate: Int = OpusAudioDefaults.SAMPLE_RATE,
    val channels: Int = OpusAudioDefaults.CHANNELS,
    val frameDurationMs: Int = OpusAudioDefaults.FRAME_DURATION_MS,
) {
    val samplesPerFrame: Int = sampleRate * frameDurationMs / 1000

    private val decoder = OpusDecoder(sampleRate, channels)
    private val pcmShortsScratch = ShortArray(samplesPerFrame * channels)

    fun decodeOpusFrame(opusPacket: ByteArray): ByteArray {
        if (opusPacket.isEmpty()) return ByteArray(0)
        val decodedSamples = decoder.decode(opusPacket, 0, opusPacket.size, pcmShortsScratch, 0, samplesPerFrame, false)
        if (decodedSamples <= 0) return ByteArray(0)
        return shortsToPcmBytes(pcmShortsScratch, decodedSamples * channels)
    }

    fun decodeOpusFrames(frames: List<ByteArray>): ByteArray {
        if (frames.isEmpty()) return ByteArray(0)
        val out = ByteArrayOutputStream(frames.size * samplesPerFrame * channels * 2)
        for (frame in frames) {
            val pcm = decodeOpusFrame(frame)
            if (pcm.isNotEmpty()) {
                out.write(pcm)
            }
        }
        return out.toByteArray()
    }
}

/**
 * 60ms PCM 切帧器（供浏览器模拟器等 PCM 下行客户端复用同一套 60ms 匀速发包器）
 */
class PcmFrameSlicer(
    sampleRate: Int = OpusAudioDefaults.SAMPLE_RATE,
    channels: Int = OpusAudioDefaults.CHANNELS,
    frameDurationMs: Int = OpusAudioDefaults.FRAME_DURATION_MS,
) {
    val pcmBytesPerFrame: Int = (sampleRate * frameDurationMs / 1000) * channels * 2
    private val buffer = ByteArrayOutputStream()

    fun slice(chunk: ByteArray): List<ByteArray> {
        if (chunk.isEmpty()) return emptyList()
        buffer.write(chunk)
        val all = buffer.toByteArray()
        if (all.size < pcmBytesPerFrame) return emptyList()

        val frames = mutableListOf<ByteArray>()
        var offset = 0
        while (offset + pcmBytesPerFrame <= all.size) {
            frames.add(all.copyOfRange(offset, offset + pcmBytesPerFrame))
            offset += pcmBytesPerFrame
        }
        buffer.reset()
        if (offset < all.size) {
            buffer.write(all, offset, all.size - offset)
        }
        return frames
    }

    fun flush(): ByteArray? {
        val remaining = buffer.toByteArray()
        buffer.reset()
        return remaining.takeIf { it.isNotEmpty() }
    }
}

internal fun pcmBytesToShorts(bytes: ByteArray, offset: Int, sampleCount: Int): ShortArray {
    val shorts = ShortArray(sampleCount)
    val bb = ByteBuffer.wrap(bytes, offset, sampleCount * 2).order(ByteOrder.LITTLE_ENDIAN)
    for (i in 0 until sampleCount) {
        shorts[i] = bb.short
    }
    return shorts
}

internal fun shortsToPcmBytes(shorts: ShortArray, sampleCount: Int): ByteArray {
    val bb = ByteBuffer.allocate(sampleCount * 2).order(ByteOrder.LITTLE_ENDIAN)
    for (i in 0 until sampleCount) {
        bb.putShort(shorts[i])
    }
    return bb.array()
}
