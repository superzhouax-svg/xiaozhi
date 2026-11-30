package com.xiaozhi.service.config

import com.xiaozhi.common.config.XiaozhiProperties
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.http.HttpHeaders
import org.springframework.http.MediaType
import org.springframework.web.reactive.function.client.WebClient
import java.net.http.HttpClient
import java.time.Duration

/**
 * 大模型 SSE WebClient 与百炼 WebSocket 客户端配置
 */
@Configuration
class WebClientConfig {

    @Bean
    fun llmWebClient(builder: WebClient.Builder, properties: XiaozhiProperties): WebClient {
        val llm = properties.ai.llm
        val apiKey = properties.ai.resolveLlmApiKey()
        val clientBuilder = builder
            .baseUrl(llm.baseUrl.trimEnd('/'))
            .defaultHeader(HttpHeaders.CONTENT_TYPE, MediaType.APPLICATION_JSON_VALUE)

        if (apiKey.isNotBlank()) {
            clientBuilder.defaultHeader(HttpHeaders.AUTHORIZATION, "Bearer $apiKey")
        }
        return clientBuilder.build()
    }

    @Bean
    fun dashScopeHttpClient(properties: XiaozhiProperties): HttpClient =
        HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(properties.ai.dashscope.timeoutSeconds))
            .build()
}
