package com.xiaozhi.service.model.dto

import jakarta.validation.constraints.NotBlank
import jakarta.validation.constraints.Size

data class CreateAgentRequest(
    @field:NotBlank(message = "智能体名称不能为空")
    @field:Size(max = 64, message = "智能体名称长度不能超过 64")
    val name: String,

    @field:Size(max = 255, message = "描述长度不能超过 255")
    val description: String = "",

    @field:NotBlank(message = "系统提示词不能为空")
    val systemPrompt: String,

    @field:Size(max = 64, message = "LLM 模型名称长度不能超过 64")
    val llmModel: String? = null,

    @field:Size(max = 64, message = "TTS 音色名称长度不能超过 64")
    val ttsVoice: String? = null,

    @field:Size(max = 64, message = "ASR 模型名称长度不能超过 64")
    val asrModel: String? = null,
)

data class UpdateAgentRequest(
    @field:Size(max = 64, message = "智能体名称长度不能超过 64")
    val name: String? = null,

    @field:Size(max = 255, message = "描述长度不能超过 255")
    val description: String? = null,

    val systemPrompt: String? = null,

    @field:Size(max = 64, message = "LLM 模型名称长度不能超过 64")
    val llmModel: String? = null,

    @field:Size(max = 64, message = "TTS 音色名称长度不能超过 64")
    val ttsVoice: String? = null,

    @field:Size(max = 64, message = "ASR 模型名称长度不能超过 64")
    val asrModel: String? = null,

    val enabled: Boolean? = null,
)
