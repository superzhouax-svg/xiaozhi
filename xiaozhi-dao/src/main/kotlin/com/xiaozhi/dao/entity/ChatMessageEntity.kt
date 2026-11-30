package com.xiaozhi.dao.entity

import com.xiaozhi.common.enums.MessageRole
import java.time.Instant

/**
 * 对话消息数据表实体 (xz_chat_message)
 */
data class ChatMessageEntity(
    var id: Long? = null,
    var sessionId: Long = 0L,
    var role: MessageRole = MessageRole.USER,
    var content: String = "",
    var createdAt: Instant = Instant.now(),
    var updatedAt: Instant = Instant.now(),
)
