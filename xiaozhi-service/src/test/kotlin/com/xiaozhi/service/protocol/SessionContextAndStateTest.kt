package com.xiaozhi.service.protocol

import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.test.runTest
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test

class SessionContextAndStateTest {

    @Test
    fun `state machine enforces valid transitions and rejects invalid transitions`() {
        val ctx = SessionContext("ws-1")
        assertEquals(DeviceSessionState.Idle, ctx.state.value)

        // Idle -> Speaking directly is invalid
        assertFalse(ctx.transitionTo(DeviceSessionState.Speaking("t1")))
        assertEquals(DeviceSessionState.Idle, ctx.state.value)

        // Idle -> Listening -> Thinking -> Speaking -> Idle
        assertTrue(ctx.transitionTo(DeviceSessionState.Listening()))
        assertTrue(ctx.appendUplinkAudioFrame(byteArrayOf(1, 2, 3)))
        assertEquals(1, ctx.drainUplinkAudioFrames().size)

        assertTrue(ctx.transitionTo(DeviceSessionState.Thinking("t1")))
        assertFalse(ctx.appendUplinkAudioFrame(byteArrayOf(4, 5))) // 非 LISTENING 丢弃上行音频

        assertTrue(ctx.transitionTo(DeviceSessionState.Speaking("t1")))
        assertTrue(ctx.transitionTo(DeviceSessionState.Idle))
        ctx.close()
    }

    @Test
    fun `turnJob cancellation aborts child coroutines and closes registered bounded channels`() = runTest {
        val ctx = SessionContext("ws-2")
        val turn = ctx.startNewTurn("voice_turn")
        val audioChannel = turn.registerChannel(Channel<ByteArray>(capacity = 8))

        val workerJob = turn.turnScope.launch {
            delay(10_000)
        }

        val cancelledTurnId = ctx.cancelCurrentTurn("user_abort")
        assertEquals(turn.turnId, cancelledTurnId)
        assertTrue(turn.turnJob.isCancelled)
        assertTrue(workerJob.isCancelled)
        assertTrue(audioChannel.isClosedForSend)

        ctx.close()
    }

    @Test
    fun `TurnMetrics computes t0-t3 stage latencies accurately`() {
        val base = 1_000_000_000L
        val metrics = TurnMetrics(turnId = "turn-42", t0Nanos = base)
        metrics.markT1AsrDone(base + 180_000_000L)
        metrics.markT2LlmFirstToken(base + 420_000_000L)
        metrics.markT3FirstAudioFrame(base + 760_000_000L)

        assertEquals(180L, metrics.asrMs())
        assertEquals(240L, metrics.llmTtftMs())
        assertEquals(340L, metrics.ttsFirstFrameMs())
        assertEquals(760L, metrics.totalTtfaMs())
        assertTrue(metrics.summary().contains("TTFA=760ms"))
    }

    @Test
    fun `PendingConfirmation supports idempotent execution tracking`() {
        val ctx = SessionContext("ws-3")
        val call = McpToolCall(
            callId = "c1",
            toolName = "device.set_volume",
            arguments = mapOf("level" to 80),
            hasSideEffect = true,
            confirmationPrompt = "确认将音量调整到 80% 吗？",
        )
        assertTrue(ctx.transitionTo(DeviceSessionState.PendingConfirmation("t1", "idem-1", call)))
        assertTrue(ctx.markIdempotencyExecuted("idem-1"))
        assertFalse(ctx.markIdempotencyExecuted("idem-1"))
        assertNotNull(ctx.state.value)
        ctx.close()
    }
}
