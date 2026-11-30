package com.xiaozhi.service.ai.audio

import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.launch
import kotlinx.coroutines.test.runTest
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import java.util.concurrent.atomic.AtomicInteger

class AudioFramePacerTest {

    @Test
    fun `paces frames at 60ms intervals with nanoTime drift compensation and zero initial delay`() = runTest {
        var fakeNowNanos = 1_000_000_000L
        val recordedDelaysMs = mutableListOf<Long>()

        val pacer = AudioFramePacer(
            frameDurationMs = 60L,
            clockNanos = { fakeNowNanos },
            delayFn = { ms ->
                recordedDelaysMs.add(ms)
                fakeNowNanos += ms * 1_000_000L
            },
        )

        val channel = Channel<ByteArray>(capacity = 8)
        channel.send(byteArrayOf(1))
        channel.send(byteArrayOf(2))
        channel.send(byteArrayOf(3))
        channel.close()

        var firstFrameMarked = false
        val sent = mutableListOf<Byte>()
        val count = pacer.pace(
            channel = channel,
            onFirstFrameSent = { firstFrameMarked = true },
        ) { frame ->
            sent.add(frame[0])
            // 模拟网络发包耗时 10ms（验证下一次 delay 自动扣减 10ms 漂移 -> 50ms）
            fakeNowNanos += 10_000_000L
        }

        assertEquals(3, count)
        assertTrue(firstFrameMarked)
        assertEquals(listOf<Byte>(1, 2, 3), sent)
        assertEquals(listOf(50L, 50L), recordedDelaysMs)
    }

    @Test
    fun `stops immediately when coroutine is cancelled for barge-in`() = runTest {
        val channel = Channel<ByteArray>(capacity = 8)
        repeat(5) { channel.send(byteArrayOf(it.toByte())) }

        val sentCount = AtomicInteger(0)
        val pacer = AudioFramePacer(frameDurationMs = 60L)

        val job = launch {
            pacer.pace(channel) {
                sentCount.incrementAndGet()
            }
        }

        // 只允许首帧立即发出后立刻打断
        testScheduler.runCurrent()
        job.cancel()
        job.join()

        assertEquals(1, sentCount.get())
        channel.close()
    }
}
