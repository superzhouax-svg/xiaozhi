package com.xiaozhi.dao.entity

import java.time.Instant

/**
 * 小智智能体人设数据表实体 (xz_agent)
 */
data class AgentEntity(
    var id: Long? = null,
    var name: String = "",
    var description: String = "",
    var systemPrompt: String = "",
    var llmModel: String = "",
    var ttsVoice: String = "",
    var asrModel: String = "",
    var enabled: Boolean = true,
    var createdAt: Instant = Instant.now(),
    var updatedAt: Instant = Instant.now(),
)
