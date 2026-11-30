package com.xiaozhi.service.model.vo

import com.xiaozhi.common.enums.MessageRole
import java.time.Instant

data class ChatSessionVO(
    val id: Long,
    val sessionKey: String,
    val deviceId: Long,
    val agentId: Long?,
    val title: String,
    val createdAt: Instant,
    val updatedAt: Instant,
)

data class ChatMessageVO(
    val id: Long,
    val sessionId: Long,
    val role: MessageRole,
    val content: String,
    val createdAt: Instant,
)

data class ChatReplyVO(
    val sessionKey: String,
    val userMessage: ChatMessageVO,
    val assistantMessage: ChatMessageVO,
)
