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
    suspend fun onError(message: String)
}

/**
 * 业务逻辑层：基于 Kotlin Coroutines 的全链路非阻塞语音通话编排服务
 * 单轮对话在独立的 turnJob (SupervisorJob) 协程树中并行运行：
 * 1. LLM SSE 拉取 + 首句激进切分 -> 有界 sentenceChannel
 * 2. TTS 流式合成 + Concentus Opus 编码 -> 有界 audioChannel
 * 3. 60ms nanoTime 匀速发包器 -> 端侧 Binary 帧
 */
interface VoiceCallService {
    /**
     * 处理端侧上行音频帧（支持 Opus 裸帧自动解码或 PCM 直通）并启动 3 协程语音回复流水线
     */
    suspend fun runVoiceTurn(
        sessionContext: SessionContext,
        turn: SessionContext.TurnHandle,
        uplinkFrames: List<ByteArray>,
        sink: VoiceCallSink,
    ): TurnMetrics

    /**
     * 处理文本输入（或 ASR 文本）并启动 3 协程语音回复流水线
     */
    suspend fun runTextToVoiceTurn(
        sessionContext: SessionContext,
        turn: SessionContext.TurnHandle,
        userText: String,
        sink: VoiceCallSink,
    ): TurnMetrics

    /**
     * 触发 MCP 工具调用：
     * - 有副作用操作进入 PENDING_CONFIRMATION 并播报确认提示语
     * - 无副作用查询先向 TTS 注入防冷场垫话（如“正在查询，请稍等。”），异步执行后播报结果
     */
    suspend fun handleMcpToolCall(
        sessionContext: SessionContext,
        turn: SessionContext.TurnHandle,
        toolCall: McpToolCall,
        sink: VoiceCallSink,
    )
}
