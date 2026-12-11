package com.xiaozhi.service.ai.llm

import com.xiaozhi.service.protocol.McpToolCall
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.reactive.asFlow
import reactor.core.publisher.Flux

data class LlmMessage(
    val role: String,
    val content: String,
)

data class LlmToolDefinition(
    val name: String,
    val description: String,
    val parameters: Map<String, Any>,
    val hasSideEffect: Boolean = false,
)

data class LlmChatRequest(
    val model: String,
    val systemPrompt: String,
    val history: List<LlmMessage>,
    val userInput: String,
    val temperature: Double = 0.7,
    val tools: List<LlmToolDefinition> = emptyList(),
)

sealed interface LlmStreamEvent {
    data class TextDelta(val text: String) : LlmStreamEvent
    data class ToolCallRequested(val toolCall: McpToolCall) : LlmStreamEvent
}

/**
 * 大模型 SSE 流式生成抽象接口（支持纯文本流与含 tool_calls 的事件流）
 */
interface LlmProvider {
    fun streamChat(request: LlmChatRequest): Flux<String>

    fun streamChatFlow(request: LlmChatRequest): Flow<String> = streamChat(request).asFlow()

    fun streamChatEvents(request: LlmChatRequest): Flow<LlmStreamEvent> =
        streamChatFlow(request).map { LlmStreamEvent.TextDelta(it) }
}
