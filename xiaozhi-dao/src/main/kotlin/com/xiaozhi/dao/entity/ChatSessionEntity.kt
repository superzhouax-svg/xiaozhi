package com.xiaozhi.dao.entity

import java.time.Instant

/**
 * 对话会话数据表实体 (xz_chat_session)
 */
data class ChatSessionEntity(
    var id: Long? = null,
    var sessionKey: String = "",
    var deviceId: Long = 0L,
    var agentId: Long? = null,
    var title: String = "新对话",
    var createdAt: Instant = Instant.now(),
    var updatedAt: Instant = Instant.now(),
)
