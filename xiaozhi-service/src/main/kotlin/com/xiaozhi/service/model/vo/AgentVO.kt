package com.xiaozhi.service.model.vo

import java.time.Instant

data class AgentVO(
    val id: Long,
    val name: String,
    val description: String,
    val systemPrompt: String,
    val llmModel: String,
    val ttsVoice: String,
    val asrModel: String,
    val enabled: Boolean,
    val createdAt: Instant,
    val updatedAt: Instant,
)
