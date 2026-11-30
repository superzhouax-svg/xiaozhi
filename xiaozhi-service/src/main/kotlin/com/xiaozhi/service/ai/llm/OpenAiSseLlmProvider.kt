package com.xiaozhi.service.ai.llm

import com.fasterxml.jackson.databind.ObjectMapper
import com.xiaozhi.common.config.XiaozhiProperties
import org.slf4j.LoggerFactory
import org.springframework.core.ParameterizedTypeReference
import org.springframework.http.MediaType
import org.springframework.http.codec.ServerSentEvent
import org.springframework.stereotype.Service
import org.springframework.web.reactive.function.client.WebClient
import reactor.core.publisher.Flux
import java.time.Duration

/**
 * OpenAI 协议兼容的大模型 SSE 流式客户端实现
 * 兼容 OpenAI / DeepSeek / 通义千问 DashScope / 豆包 / Kimi / Ollama 等 SSE 流式接口。
 * 未配置 apiKey 时自动降级为本地模拟流式输出，确保脚手架零配置即可启动与测试。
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
            return simulateStream(request)
        }

        val messages = buildList {
            if (request.systemPrompt.isNotBlank()) {
                add(mapOf("role" to "system", "content" to request.systemPrompt))
            }
            request.history.forEach { msg ->
                add(mapOf("role" to msg.role, "content" to msg.content))
            }
            add(mapOf("role" to "user", "content" to request.userInput))
        }

        val payload = mapOf(
            "model" to request.model,
            "messages" to messages,
            "temperature" to request.temperature,
            "stream" to true,
        )

        return llmWebClient.post()
            .uri("/chat/completions")
            .accept(MediaType.TEXT_EVENT_STREAM)
            .bodyValue(payload)
            .retrieve()
            .bodyToFlux(sseTypeRef)
            .timeout(Duration.ofSeconds(llmConfig.timeoutSeconds))
            .handle<String> { event, sink ->
                val data = event.data()?.trim()
                if (!data.isNullOrEmpty()) {
                    sink.next(data)
                }
            }
            .takeUntil { data -> data == "[DONE]" }
            .filter { data -> data != "[DONE]" }
            .handle<String> { data, sink ->
                val delta = extractDeltaContent(data)
                if (!delta.isNullOrEmpty()) {
                    sink.next(delta)
                }
            }
    }

    internal fun extractDeltaContent(rawJson: String): String? {
        return try {
            val root = objectMapper.readTree(rawJson)
            val contentNode = root.path("choices").path(0).path("delta").path("content")
            if (contentNode.isMissingNode || contentNode.isNull) null else contentNode.asText()
        } catch (ex: Exception) {
            log.warn("Failed to parse LLM SSE chunk: {}", rawJson)
            null
        }
    }

    private fun simulateStream(request: LlmChatRequest): Flux<String> {
        val text = "你好，我是小智。我已经收到你说的“${request.userInput}”。当前处于本地流式联调模式，配置大模型 API Key 后即可接入真实语音对话！"
        return Flux.fromIterable(text.chunked(4))
            .delayElements(Duration.ofMillis(15))
    }
}
