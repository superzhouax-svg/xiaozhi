package com.xiaozhi.service.protocol

/**
 * 单路 ESP32 设备的显式生命周期状态机（严禁使用散落的 Boolean 标志位控制状态流转）
 */
sealed interface DeviceSessionState {

    val name: String

    /** 空闲待机态 */
    data object Idle : DeviceSessionState {
        override val name: String = "IDLE"
    }

    /** 端侧正在采集并上行音频帧 */
    data class Listening(
        val mode: String = "manual",
        val startedAtNanos: Long = System.nanoTime(),
    ) : DeviceSessionState {
        override val name: String = "LISTENING"
    }

    /** 已结束收音，正在执行 ASR 识别与 LLM 推理 */
    data class Thinking(
        val turnId: String,
    ) : DeviceSessionState {
        override val name: String = "THINKING"
    }

    /** 正在通过 60ms 匀速发包器向端侧下发语音音频帧 */
    data class Speaking(
        val turnId: String,
    ) : DeviceSessionState {
        override val name: String = "SPEAKING"
    }

    /** 有副作用的 MCP 工具调用前，等待用户语音二次确认（含幂等键） */
    data class PendingConfirmation(
        val turnId: String,
        val idempotencyKey: String,
        val toolCall: McpToolCall,
        val createdAtMillis: Long = System.currentTimeMillis(),
    ) : DeviceSessionState {
        override val name: String = "PENDING_CONFIRMATION"
    }

    /** 本轮对话已被端侧 abort 或新唤醒打断 */
    data class Aborted(
        val turnId: String?,
        val reason: String,
    ) : DeviceSessionState {
        override val name: String = "ABORTED"
    }

    fun canTransitionTo(target: DeviceSessionState): Boolean = when (this) {
        Idle -> target is Listening || target is Thinking || target is PendingConfirmation || target is Aborted
        is Listening -> target is Thinking || target is Idle || target is Aborted || target is Listening
        is Thinking -> target is Speaking || target is PendingConfirmation || target is Idle || target is Aborted || target is Listening
        is Speaking -> target is Idle || target is PendingConfirmation || target is Aborted || target is Listening
        is PendingConfirmation -> target is Listening || target is Thinking || target is Speaking || target is Idle || target is Aborted
        is Aborted -> target is Idle || target is Listening || target is Thinking
    }
}
