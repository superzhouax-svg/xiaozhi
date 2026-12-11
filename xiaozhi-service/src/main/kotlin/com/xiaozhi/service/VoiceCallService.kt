package com.xiaozhi.service

import com.xiaozhi.service.protocol.McpToolCall
import com.xiaozhi.service.protocol.SessionContext
import com.xiaozhi.service.protocol.TurnMetrics

/**
 * 语音通话非阻塞事件输出回调（将 Service 层协程流水线与底层 WebSocket 传输解耦）
 */
interface VoiceCallSink {
    suspend fun onStt(text: String)
    suspend fun onLlmDelta(delta: String, emotion: String? = null)
    suspend fun onTtsStart(voice: String, format: String, sampleRate: Int)
    suspend fun onTtsSentenceStart(sentence: String)
    suspend fun onAudioFrame(frame: ByteArray)
    suspend fun onTtsStop(fullText: String, reason: String? = null)
    suspend fun onMetrics(metrics: TurnMetrics) {}
    suspend fun onError(message: String)
}

/**
 * 业务逻辑层：基于 Kotlin Coroutines 的全链路非阻塞语音通话编排服务
 */
interface VoiceCallService {
    /**
     * 在 listen(start) 瞬间同步预建有界流式 ASR 帧缓冲并异步建连百炼 Paraformer，
     * 彻底消除前 200ms 握手丢帧吞字，并挂载单次收音最大时长看门狗（防断网空挂计费）。
     */
    fun beginStreamingAsr(
        sessionContext: SessionContext,
        onAutoSentenceEnd: ((String) -> Unit)? = null,
        onListenTimeout: (() -> Unit)? = null,
    )

    /**
     * 结束流式 ASR 并立刻进入三协程语音回复流水线（优先消费流式 ASR 结果，未开启时兜底解码 fallbackUplinkFrames）
     */
    suspend fun finishStreamingVoiceTurn(
        sessionContext: SessionContext,
        turn: SessionContext.TurnHandle,
        fallbackUplinkFrames: List<ByteArray>,
        sink: VoiceCallSink,
    ): TurnMetrics

    /**
     * 一次性音频帧入口（兼容单元测试或非流式上行场景）
     */
    suspend fun runVoiceTurn(
        sessionContext: SessionContext,
        turn: SessionContext.TurnHandle,
        uplinkFrames: List<ByteArray>,
        sink: VoiceCallSink,
    ): TurnMetrics

    /**
     * 处理文本输入（或 ASR 识别文本），经大模型 SSE + 情绪解析 + 双向 MCP 工具闭环 + 单条 CosyVoice 双向流语音回复
     */
    suspend fun runTextToVoiceTurn(
        sessionContext: SessionContext,
        turn: SessionContext.TurnHandle,
        userText: String,
        sink: VoiceCallSink,
    ): TurnMetrics

    /**
     * 触发 MCP 工具调用（无副作用注入防冷场垫话，有副作用进入 PENDING_CONFIRMATION 二次确认）
     */
    suspend fun handleMcpToolCall(
        sessionContext: SessionContext,
        turn: SessionContext.TurnHandle,
        toolCall: McpToolCall,
        sink: VoiceCallSink,
    )
}
