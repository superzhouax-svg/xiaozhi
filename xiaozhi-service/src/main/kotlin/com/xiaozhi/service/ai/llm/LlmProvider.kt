package com.xiaozhi.service.ai.llm

import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.reactive.asFlow
import reactor.core.publisher.Flux

data class LlmMessage(
    val role: String,
    val content: String,
)

data class LlmChatRequest(
    val model: String,
    val systemPrompt: String,
    val history: List<LlmMessage>,
    val userInput: String,
    val temperature: Double = 0.7,
)

/**
 * 大模型 SSE 流式生成抽象接口（同时提供 Kotlin Coroutines Flow 与 Reactor Flux 视图）
 */
interface LlmProvider {
    fun streamChat(request: LlmChatRequest): Flux<String>

    fun streamChatFlow(request: LlmChatRequest): Flow<String> = streamChat(request).asFlow()
}
