package com.xiaozhi.web.controller

import com.xiaozhi.common.response.ApiResponse
import com.xiaozhi.common.response.PageResponse
import com.xiaozhi.service.ChatService
import com.xiaozhi.service.model.dto.CreateSessionRequest
import com.xiaozhi.service.model.dto.SendMessageRequest
import com.xiaozhi.service.model.vo.ChatMessageVO
import com.xiaozhi.service.model.vo.ChatReplyVO
import com.xiaozhi.service.model.vo.ChatSessionVO
import jakarta.validation.Valid
import org.slf4j.LoggerFactory
import org.springframework.http.HttpStatus
import org.springframework.http.MediaType
import org.springframework.web.bind.annotation.DeleteMapping
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.PathVariable
import org.springframework.web.bind.annotation.PostMapping
import org.springframework.web.bind.annotation.RequestBody
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.RequestParam
import org.springframework.web.bind.annotation.ResponseStatus
import org.springframework.web.bind.annotation.RestController
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter

@RestController
@RequestMapping("/api/v1/chat")
class ChatController(
    private val chatService: ChatService,
) {

    private val log = LoggerFactory.getLogger(javaClass)

    @PostMapping("/sessions")
    @ResponseStatus(HttpStatus.CREATED)
    fun createSession(@Valid @RequestBody request: CreateSessionRequest): ApiResponse<ChatSessionVO> =
        ApiResponse.ok(chatService.createSession(request), "会话创建成功")

    @GetMapping("/sessions/{sessionKey}")
    fun getSession(@PathVariable sessionKey: String): ApiResponse<ChatSessionVO> =
        ApiResponse.ok(chatService.getSession(sessionKey))

    @GetMapping("/devices/{deviceId}/sessions")
    fun listSessionsByDevice(
        @PathVariable deviceId: Long,
        @RequestParam(defaultValue = "0") page: Int,
        @RequestParam(defaultValue = "20") size: Int,
    ): ApiResponse<PageResponse<ChatSessionVO>> =
        ApiResponse.ok(chatService.listSessionsByDevice(deviceId, page, size))

    @GetMapping("/sessions/{sessionKey}/messages")
    fun listMessages(@PathVariable sessionKey: String): ApiResponse<List<ChatMessageVO>> =
        ApiResponse.ok(chatService.listMessages(sessionKey))

    @PostMapping("/sessions/{sessionKey}/messages")
    fun sendMessage(
        @PathVariable sessionKey: String,
        @Valid @RequestBody request: SendMessageRequest,
    ): ApiResponse<ChatReplyVO> =
        ApiResponse.ok(chatService.sendMessage(sessionKey, request))

    /**
     * 大模型 SSE 流式对话接口（text/event-stream）
     */
    @PostMapping(
        path = ["/sessions/{sessionKey}/stream"],
        produces = [MediaType.TEXT_EVENT_STREAM_VALUE],
    )
    fun streamMessage(
        @PathVariable sessionKey: String,
        @Valid @RequestBody request: SendMessageRequest,
    ): SseEmitter {
        val emitter = SseEmitter(120_000L)
        val disposable = chatService.streamMessage(sessionKey, request).subscribe(
            { delta ->
                try {
                    emitter.send(SseEmitter.event().name("delta").data(mapOf("content" to delta)))
                } catch (ex: Exception) {
                    log.debug("Client disconnected during SSE stream: sessionKey={}", sessionKey)
                    emitter.completeWithError(ex)
                }
            },
            { error ->
                log.warn("SSE stream failed for sessionKey={}: {}", sessionKey, error.message)
                try {
                    emitter.send(
                        SseEmitter.event()
                            .name("error")
                            .data(mapOf("message" to (error.message ?: "流式回复失败"))),
                    )
                } catch (_: Exception) {
                    // ignore if client already closed
                }
                emitter.complete()
            },
            {
                try {
                    emitter.send(SseEmitter.event().name("done").data(mapOf("sessionKey" to sessionKey)))
                } catch (_: Exception) {
                    // ignore if client already closed
                }
                emitter.complete()
            },
        )

        emitter.onCompletion { disposable.dispose() }
        emitter.onTimeout {
            disposable.dispose()
            emitter.complete()
        }
        emitter.onError { disposable.dispose() }

        return emitter
    }

    @DeleteMapping("/sessions/{sessionKey}")
    fun deleteSession(@PathVariable sessionKey: String): ApiResponse<Unit> {
        chatService.deleteSession(sessionKey)
        return ApiResponse.ok(message = "会话已删除")
    }
}
