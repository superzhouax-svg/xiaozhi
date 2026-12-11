package com.xiaozhi.service.ai.llm

import com.fasterxml.jackson.databind.ObjectMapper
import com.xiaozhi.common.config.XiaozhiProperties
import com.xiaozhi.service.protocol.McpToolCall
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.reactive.asFlow
import org.slf4j.LoggerFactory
import org.springframework.core.ParameterizedTypeReference
import org.springframework.http.MediaType
import org.springframework.http.codec.ServerSentEvent
import org.springframework.stereotype.Service
import org.springframework.web.reactive.function.client.WebClient
import reactor.core.publisher.Flux
import java.time.Duration
import java.util.UUID

/**
 * OpenAI 协议兼容的大模型 SSE 流式客户端实现（默认适配阿里云百炼兼容模式）
 * 支持增量文本 `delta.content` 与流式工具调用 `delta.tool_calls` 完整解析。
 * 未配置 API Key 时自动降级为本地模拟流式输出（同样支持情绪标签与工具调用演示）。
 */
@Service
class OpenAiSseLlmProvider(
    private val llmWebClient: WebClient,
    private val objectMapper: ObjectMapper,
    private val properties: XiaozhiProperties,
) : LlmProvider {

    private val log = LoggerFactory.getLogger(javaClass)
    private val sseTypeRef = object : ParameterizedTypeReference<ServerSentEvent<String>>() {}

    override fun streamChat(request: LlmChatRequest): Flux<String> {
        val llmConfig = properties.ai.llm
        if (properties.ai.resolveLlmApiKey().isBlank()) {
            log.debug("LLM apiKey is blank; using local simulated SSE stream for model={}", request.model)
            return simulateTextFlux(request)
        }

        return llmWebClient.post()
            .uri("/chat/completions")
            .accept(MediaType.TEXT_EVENT_STREAM)
            .bodyValue(buildPayload(request, includeTools = false))
            .retrieve()
            .bodyToFlux(sseTypeRef)
            .timeout(Duration.ofSeconds(llmConfig.timeoutSeconds))
            .handle<String> { event, sink ->
                val data = event.data()?.trim()
                if (!data.isNullOrEmpty()) sink.next(data)
            }
            .takeUntil { data -> data == "[DONE]" }
            .filter { data -> data != "[DONE]" }
            .handle<String> { data, sink ->
                val delta = extractDeltaContent(data)
                if (!delta.isNullOrEmpty()) sink.next(delta)
            }
    }

    override fun streamChatEvents(request: LlmChatRequest): Flow<LlmStreamEvent> {
        if (properties.ai.resolveLlmApiKey().isBlank()) {
            return simulateEventFlow(request)
        }

        val llmConfig = properties.ai.llm
        val sideEffectMap = request.tools.associate { it.name to it.hasSideEffect }

        return flow {
            val pendingTools = linkedMapOf<Int, ToolCallAccumulator>()

            val rawDataFlow = llmWebClient.post()
                .uri("/chat/completions")
                .accept(MediaType.TEXT_EVENT_STREAM)
                .bodyValue(buildPayload(request, includeTools = request.tools.isNotEmpty()))
                .retrieve()
                .bodyToFlux(sseTypeRef)
                .timeout(Duration.ofSeconds(llmConfig.timeoutSeconds))
                .handle<String> { event, sink ->
                    val data = event.data()?.trim()
                    if (!data.isNullOrEmpty()) sink.next(data)
                }
                .takeUntil { data -> data == "[DONE]" }
                .filter { data -> data != "[DONE]" }
                .asFlow()

            rawDataFlow.collect { rawJson ->
                parseSseChunk(rawJson, pendingTools)?.let { text ->
                    emit(LlmStreamEvent.TextDelta(text))
                }
            }

            pendingTools.values.forEach { acc ->
                val toolName = acc.name.toString().trim()
                if (toolName.isNotEmpty()) {
                    val args = parseArguments(acc.arguments.toString())
                    val callId = acc.id.ifBlank { UUID.randomUUID().toString().substring(0, 8) }
                    emit(
                        LlmStreamEvent.ToolCallRequested(
                            McpToolCall(
                                callId = callId,
                                toolName = toolName,
                                arguments = args,
                                hasSideEffect = sideEffectMap[toolName] ?: false,
                            ),
                        ),
                    )
                }
            }
        }
    }

    internal fun parseSseChunk(
        rawJson: String,
        pendingTools: MutableMap<Int, ToolCallAccumulator>,
    ): String? {
        val root = try {
            objectMapper.readTree(rawJson)
        } catch (ex: Exception) {
            log.warn("Failed to parse LLM SSE chunk: {}", rawJson)
            return null
        }

        val delta = root.path("choices").path(0).path("delta")
        if (delta.isMissingNode || delta.isNull) return null

        val toolCallsNode = delta.path("tool_calls")
        if (toolCallsNode.isArray) {
            for (tc in toolCallsNode) {
                val index = tc.path("index").asInt(0)
                val acc = pendingTools.computeIfAbsent(index) { ToolCallAccumulator() }
                tc.path("id").asText("").takeIf { it.isNotBlank() }?.let { acc.id = it }
                val fn = tc.path("function")
                fn.path("name").asText("").takeIf { it.isNotEmpty() }?.let { acc.name.append(it) }
                fn.path("arguments").asText("").takeIf { it.isNotEmpty() }?.let { acc.arguments.append(it) }
            }
        }

        val contentNode = delta.path("content")
        return if (contentNode.isMissingNode || contentNode.isNull) null else contentNode.asText().takeIf { it.isNotEmpty() }
    }

    internal fun extractDeltaContent(rawJson: String): String? =
        parseSseChunk(rawJson, mutableMapOf())

    private fun buildPayload(request: LlmChatRequest, includeTools: Boolean): Map<String, Any> {
        val messages = buildList {
            if (request.systemPrompt.isNotBlank()) {
                add(mapOf("role" to "system", "content" to request.systemPrompt))
            }
            request.history.forEach { msg ->
                add(mapOf("role" to msg.role, "content" to msg.content))
            }
            add(mapOf("role" to "user", "content" to request.userInput))
        }

        return buildMap {
            put("model", request.model)
            put("messages", messages)
            put("temperature", request.temperature)
            put("stream", true)
            if (includeTools && request.tools.isNotEmpty()) {
                put(
                    "tools",
                    request.tools.map { tool ->
                        mapOf(
                            "type" to "function",
                            "function" to mapOf(
                                "name" to tool.name,
                                "description" to tool.description,
                                "parameters" to tool.parameters,
                            ),
                        )
                    },
                )
            }
        }
    }

    @Suppress("UNCHECKED_CAST")
    private fun parseArguments(rawArgs: String): Map<String, Any?> {
        if (rawArgs.isBlank()) return emptyMap()
        return try {
            objectMapper.readValue(rawArgs, Map::class.java) as Map<String, Any?>
        } catch (_: Exception) {
            mapOf("raw" to rawArgs)
        }
    }

    private fun simulateTextFlux(request: LlmChatRequest): Flux<String> {
        val text = "[happy]你好，我是小智。我已经收到你说的“${request.userInput}”。当前处于本地流式联调模式，配置百炼 API Key 后即可接入真实语音对话！"
        return Flux.fromIterable(text.chunked(4))
            .delayElements(Duration.ofMillis(15))
    }

    private fun simulateEventFlow(request: LlmChatRequest): Flow<LlmStreamEvent> = flow {
        val input = request.userInput
        if (request.tools.isNotEmpty()) {
            if (input.contains("几点") || input.contains("时间") || input.contains("日期")) {
                emit(
                    LlmStreamEvent.ToolCallRequested(
                        McpToolCall(
                            callId = "sim-time-${UUID.randomUUID().toString().substring(0, 6)}",
                            toolName = "get_current_time",
                            hasSideEffect = false,
                        ),
                    ),
                )
                return@flow
            }
            if (input.contains("关灯") || input.contains("调音量") || input.contains("开灯")) {
                emit(
                    LlmStreamEvent.ToolCallRequested(
                        McpToolCall(
                            callId = "sim-dev-${UUID.randomUUID().toString().substring(0, 6)}",
                            toolName = "device_control",
                            arguments = mapOf("action" to input),
                            hasSideEffect = true,
                            confirmationPrompt = "即将执行硬件控制「$input」，请说“确认”继续，或说“取消”放弃。",
                        ),
                    ),
                )
                return@flow
            }
        }

        val text = "[happy]你好，我是小智。我已经收到你说的“$input”。当前处于本地流式联调模式，配置百炼 API Key 后即可接入真实语音对话！"
        for (chunk in text.chunked(4)) {
            delay(15)
            emit(LlmStreamEvent.TextDelta(chunk))
        }
    }

    internal class ToolCallAccumulator {
        var id: String = ""
        val name: StringBuilder = StringBuilder()
        val arguments: StringBuilder = StringBuilder()
    }
}
