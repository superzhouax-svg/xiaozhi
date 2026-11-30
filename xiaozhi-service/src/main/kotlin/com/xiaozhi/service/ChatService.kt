package com.xiaozhi.service

import com.xiaozhi.common.response.PageResponse
import com.xiaozhi.service.model.dto.CreateSessionRequest
import com.xiaozhi.service.model.dto.SendMessageRequest
import com.xiaozhi.service.model.vo.ChatMessageVO
import com.xiaozhi.service.model.vo.ChatReplyVO
import com.xiaozhi.service.model.vo.ChatSessionVO
import reactor.core.publisher.Flux

interface ChatService {
    fun createSession(request: CreateSessionRequest): ChatSessionVO
    fun getSession(sessionKey: String): ChatSessionVO
    fun listSessionsByDevice(deviceId: Long, page: Int, size: Int): PageResponse<ChatSessionVO>
    fun listMessages(sessionKey: String): List<ChatMessageVO>
    fun sendMessage(sessionKey: String, request: SendMessageRequest): ChatReplyVO
    fun streamMessage(sessionKey: String, request: SendMessageRequest): Flux<String>
    fun deleteSession(sessionKey: String)
}
