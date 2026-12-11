package com.xiaozhi.service.protocol

import com.fasterxml.jackson.annotation.JsonInclude
import com.fasterxml.jackson.annotation.JsonProperty

/**
 * xiaozhi-esp32 端云通信协议 DTO 定义
 * Text 帧仅承载 JSON 信令，Binary 帧仅承载裸 Opus（或模拟器协商的 PCM）音频数据包。
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
data class AudioParams(
    val format: String = "opus",
    @JsonProperty("input_format")
    val inputFormat: String? = null,
    @JsonProperty("output_format")
    val outputFormat: String? = null,
    @JsonProperty("sample_rate")
    val sampleRate: Int = 16000,
    val channels: Int = 1,
    @JsonProperty("frame_duration")
    val frameDuration: Int = 60,
) {
    fun resolvedInputFormat(): String = (inputFormat ?: format).lowercase()
    fun resolvedOutputFormat(): String = (outputFormat ?: format).lowercase()
}

@JsonInclude(JsonInclude.Include.NON_NULL)
data class HelloResponseFrame(
    val type: String = "hello",
    val version: Int = 1,
    @JsonProperty("session_id")
    val sessionId: String,
    val transport: String = "websocket",
    @JsonProperty("ai_mode")
    val aiMode: String,
    @JsonProperty("audio_params")
    val audioParams: AudioParams,
    @JsonProperty("server_time")
    val serverTime: Long,
)

@JsonInclude(JsonInclude.Include.NON_NULL)
data class SttFrame(
    val type: String = "stt",
    val text: String,
)

@JsonInclude(JsonInclude.Include.NON_NULL)
data class LlmFrame(
    val type: String = "llm",
    val text: String? = null,
    val delta: String? = null,
    val emotion: String? = null,
)

@JsonInclude(JsonInclude.Include.NON_NULL)
data class TtsFrame(
    val type: String = "tts",
    val state: String, // start | sentence_start | stop
    val text: String? = null,
    val voice: String? = null,
    val format: String? = null,
    @JsonProperty("sample_rate")
    val sampleRate: Int? = null,
    val reason: String? = null,
)

@JsonInclude(JsonInclude.Include.NON_NULL)
data class TurnMetricsFrame(
    val type: String = "metrics",
    @JsonProperty("turn_id")
    val turnId: String,
    @JsonProperty("asr_ms")
    val asrMs: Long? = null,
    @JsonProperty("llm_ttft_ms")
    val llmTtftMs: Long? = null,
    @JsonProperty("tts_encode_ms")
    val ttsEncodeMs: Long? = null,
    @JsonProperty("ttfa_ms")
    val ttfaMs: Long? = null,
)

@JsonInclude(JsonInclude.Include.NON_NULL)
data class McpToolCall(
    val callId: String,
    val toolName: String,
    val arguments: Map<String, Any?> = emptyMap(),
    val hasSideEffect: Boolean = false,
    val confirmationPrompt: String? = null,
)

@JsonInclude(JsonInclude.Include.NON_NULL)
data class McpEnvelopeFrame(
    val type: String = "mcp",
    @JsonProperty("session_id")
    val sessionId: String,
    val payload: Map<String, Any?>,
)

/**
 * 兼容 xiaozhi-esp32 官方固件的顶层 OTA 响应格式
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
data class OfficialOtaResponse(
    val websocket: OfficialOtaWebSocket,
    val firmware: OfficialOtaFirmware,
    @JsonProperty("server_time")
    val serverTime: OfficialOtaServerTime,
    val activation: OfficialOtaActivation? = null,
)

data class OfficialOtaWebSocket(
    val url: String,
    val token: String = "",
    val version: Int = 1,
)

data class OfficialOtaFirmware(
    val version: String,
    val url: String,
    val force: Int = 0,
)

data class OfficialOtaServerTime(
    val timestamp: Long,
    @JsonProperty("timezone_offset")
    val timezoneOffset: Int = 480,
)

data class OfficialOtaActivation(
    val code: String,
    val message: String,
)
