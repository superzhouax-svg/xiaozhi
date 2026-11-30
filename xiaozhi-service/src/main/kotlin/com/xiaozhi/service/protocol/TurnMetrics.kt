package com.xiaozhi.service.protocol

import java.util.concurrent.atomic.AtomicLong

/**
 * 单轮语音对话端到端耗时埋点：
 * - t0: 端侧收音结束 (listen stop / text 触发)
 * - t1: ASR 最终文本返回
 * - t2: LLM 首 Token 到达
 * - t3: 首帧 Opus/PCM 音频下发
 */
class TurnMetrics(
    val turnId: String,
    val t0Nanos: Long = System.nanoTime(),
) {
    private val t1Ref = AtomicLong(-1L)
    private val t2Ref = AtomicLong(-1L)
    private val t3Ref = AtomicLong(-1L)

    fun markT1AsrDone(nowNanos: Long = System.nanoTime()) {
        t1Ref.compareAndSet(-1L, nowNanos)
    }

    fun markT2LlmFirstToken(nowNanos: Long = System.nanoTime()) {
        t2Ref.compareAndSet(-1L, nowNanos)
    }

    fun markT3FirstAudioFrame(nowNanos: Long = System.nanoTime()) {
        t3Ref.compareAndSet(-1L, nowNanos)
    }

    val t1Nanos: Long? get() = t1Ref.get().takeIf { it >= 0L }
    val t2Nanos: Long? get() = t2Ref.get().takeIf { it >= 0L }
    val t3Nanos: Long? get() = t3Ref.get().takeIf { it >= 0L }

    fun asrMs(): Long? = t1Nanos?.let { nanosToMs(it - t0Nanos) }
    fun llmTtftMs(): Long? {
        val t2 = t2Nanos ?: return null
        val baseline = t1Nanos ?: t0Nanos
        return nanosToMs(t2 - baseline)
    }

    fun ttsFirstFrameMs(): Long? {
        val t2 = t2Nanos ?: return null
        val t3 = t3Nanos ?: return null
        return nanosToMs(t3 - t2)
    }

    fun totalTtfaMs(): Long? = t3Nanos?.let { nanosToMs(it - t0Nanos) }

    fun summary(): String =
        "turnId=$turnId | ASR=${asrMs() ?: "-"}ms | LLM_TTFT=${llmTtftMs() ?: "-"}ms | " +
            "TTS+Encode=${ttsFirstFrameMs() ?: "-"}ms | TTFA=${totalTtfaMs() ?: "-"}ms"

    private fun nanosToMs(nanos: Long): Long = (nanos.coerceAtLeast(0L)) / 1_000_000L
}
