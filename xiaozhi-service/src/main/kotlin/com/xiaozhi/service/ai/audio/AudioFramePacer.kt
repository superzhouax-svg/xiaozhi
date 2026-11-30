package com.xiaozhi.service.ai.audio

import kotlinx.coroutines.channels.ReceiveChannel
import kotlinx.coroutines.delay

/**
 * 60ms 匀速发包器（基于 System.nanoTime() 绝对时间轴校准漂移 + 非阻塞 coroutine delay）：
 * - 严禁使用 Thread.sleep()
 * - 首帧 0 等待立即下发以压缩 TTFA (t3)
 * - 后续每帧严格按 startNanos + frameIndex * frameDurationNanos 对齐节奏，防止 ESP32 端侧缓冲区溢出
 * - 下游协程取消（abort / 新唤醒）时立即中断，无旧帧残留
 */
class AudioFramePacer(
    private val frameDurationMs: Long = OpusAudioDefaults.FRAME_DURATION_MS.toLong(),
    private val clockNanos: () -> Long = System::nanoTime,
    private val delayFn: suspend (Long) -> Unit = { ms -> delay(ms) },
) {
    private val frameDurationNanos: Long = frameDurationMs * 1_000_000L

    suspend fun pace(
        channel: ReceiveChannel<ByteArray>,
        onFirstFrameSent: () -> Unit = {},
        sendFrame: suspend (ByteArray) -> Unit,
    ): Int {
        var frameIndex = 0L
        var startNanos = 0L

        for (frame in channel) {
            if (frameIndex == 0L) {
                startNanos = clockNanos()
            } else {
                val targetNanos = startNanos + frameIndex * frameDurationNanos
                val remainingNanos = targetNanos - clockNanos()
                if (remainingNanos >= 1_000_000L) {
                    delayFn(remainingNanos / 1_000_000L)
                }
            }

            sendFrame(frame)
            if (frameIndex == 0L) {
                onFirstFrameSent()
            }
            frameIndex++
        }
        return frameIndex.toInt()
    }
}
