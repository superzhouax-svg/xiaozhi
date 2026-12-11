package com.xiaozhi.common.config

import org.springframework.boot.context.properties.ConfigurationProperties

/**
 * 小智后端全局配置项 (application.yml -> xiaozhi.*)
 */
@ConfigurationProperties(prefix = "xiaozhi")
data class XiaozhiProperties(
    val websocket: WebSocketProperties = WebSocketProperties(),
    val ota: OtaProperties = OtaProperties(),
    val ai: AiProperties = AiProperties(),
    val security: SecurityProperties = SecurityProperties(),
    val cors: CorsProperties = CorsProperties(),
) {
    data class WebSocketProperties(
        val path: String = "/ws/xiaozhi",
        val publicUrl: String = "ws://localhost:8080/ws/xiaozhi",
        val allowedOrigins: List<String> = listOf("*"),
    )

    data class OtaProperties(
        val latestFirmwareVersion: String = "1.0.0",
        val firmwareDownloadUrl: String = "",
        val forceUpdate: Boolean = false,
    )

    data class AiProperties(
        val dashscope: DashScopeProperties = DashScopeProperties(),
        val llm: LlmProperties = LlmProperties(),
        val tts: TtsProperties = TtsProperties(),
        val asr: AsrProperties = AsrProperties(),
        val maxContextMessages: Int = 20,
    ) {
        /**
         * 阿里云百炼（DashScope）统一凭证与推理端点
         */
        data class DashScopeProperties(
            val apiKey: String = "",
            val wsInferenceUrl: String = "wss://dashscope.aliyuncs.com/api-ws/v1/inference/",
            val timeoutSeconds: Long = 30,
        )

        data class LlmProperties(
            val provider: String = "dashscope",
            val baseUrl: String = "https://dashscope.aliyuncs.com/compatible-mode/v1",
            val apiKey: String = "",
            val defaultModel: String = "qwen-flash",
            val temperature: Double = 0.7,
            val timeoutSeconds: Long = 60,
        )

        data class TtsProperties(
            val provider: String = "dashscope",
            val model: String = "cosyvoice-v2",
            val defaultVoice: String = "longxiaochun_v2",
            val audioFormat: String = "pcm",
            val sampleRate: Int = 16000,
            val volume: Int = 50,
            val rate: Double = 1.0,
            val pitch: Double = 1.0,
        )

        data class AsrProperties(
            val provider: String = "dashscope",
            val defaultModel: String = "paraformer-realtime-v2",
            val sampleRate: Int = 16000,
            val language: String = "zh",
            val maxListenSeconds: Long = 60,
        )

        /** 优先取各能力独立 Key，未单独配置时统一复用百炼 DASHSCOPE_API_KEY */
        fun resolveLlmApiKey(): String = llm.apiKey.ifBlank { dashscope.apiKey }
    }

    /**
     * 安全鉴权与限流防刷配置（留空默认放行方便本地开发，公网部署配置环境变量即生效）
     */
    data class SecurityProperties(
        val adminApiKey: String = "",
        val wsTokenSecret: String = "",
        val wsTokenTtlHours: Long = 24,
        val maxConcurrentSessionsPerDevice: Int = 2,
        val maxTurnsPerMinutePerDevice: Int = 20,
    )

    data class CorsProperties(
        val allowedOriginPatterns: List<String> = listOf("*"),
    )
}
