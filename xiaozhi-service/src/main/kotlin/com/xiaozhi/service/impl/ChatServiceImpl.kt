package com.xiaozhi.service.impl

import com.xiaozhi.common.config.XiaozhiProperties
import com.xiaozhi.common.enums.DeviceStatus
import com.xiaozhi.common.enums.MessageRole
import com.xiaozhi.common.exception.BusinessException
import com.xiaozhi.common.exception.ErrorCode
import com.xiaozhi.common.response.PageResponse
import com.xiaozhi.dao.entity.ChatMessageEntity
import com.xiaozhi.dao.entity.ChatSessionEntity
import com.xiaozhi.dao.mapper.AgentMapper
import com.xiaozhi.dao.mapper.ChatMessageMapper
import com.xiaozhi.dao.mapper.ChatSessionMapper
import com.xiaozhi.dao.mapper.DeviceMapper
import com.xiaozhi.service.ChatService
import com.xiaozhi.service.ai.llm.LlmChatRequest
import com.xiaozhi.service.ai.llm.LlmMessage
import com.xiaozhi.service.ai.llm.LlmProvider
import com.xiaozhi.service.converter.toVO
import com.xiaozhi.service.model.dto.CreateSessionRequest
import com.xiaozhi.service.model.dto.SendMessageRequest
import com.xiaozhi.service.model.vo.ChatMessageVO
import com.xiaozhi.service.model.vo.ChatReplyVO
import com.xiaozhi.service.model.vo.ChatSessionVO
import org.slf4j.LoggerFactory
import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional
import reactor.core.publisher.Flux
import reactor.core.scheduler.Schedulers
import java.time.Instant
import java.util.UUID

@Service
class ChatServiceImpl(
    private val deviceMapper: DeviceMapper,
    private val agentMapper: AgentMapper,
    private val sessionMapper: ChatSessionMapper,
    private val messageMapper: ChatMessageMapper,
    private val llmProvider: LlmProvider,
    private val properties: XiaozhiProperties,
) : ChatService {

    private val log = LoggerFactory.getLogger(javaClass)

    companion object {
        private const val DEFAULT_SYSTEM_PROMPT = "你是小智，一个友好、口语化、简洁的智能语音通话助手。回答请尽量自然简短，适合语音播报。"
    }

    @Transactional
    override fun createSession(request: CreateSessionRequest): ChatSessionVO {
        val device = deviceMapper.selectById(request.deviceId)
            ?: throw BusinessException(ErrorCode.DEVICE_NOT_FOUND, "未找到设备 ID: ${request.deviceId}")
        if (device.status == DeviceStatus.DISABLED) {
            throw BusinessException(ErrorCode.DEVICE_DISABLED)
        }

        val resolvedAgentId = request.agentId ?: device.agentId
        resolvedAgentId?.let { agentId ->
            if (agentMapper.countById(agentId) == 0L) {
                throw BusinessException(ErrorCode.AGENT_NOT_FOUND, "未找到智能体 ID: $agentId")
            }
        }

        val now = Instant.now()
        val session = ChatSessionEntity(
            sessionKey = UUID.randomUUID().toString().replace("-", ""),
            deviceId = requireNotNull(device.id),
            agentId = resolvedAgentId,
            title = request.title?.takeIf { it.isNotBlank() }?.trim() ?: "新对话",
            createdAt = now,
            updatedAt = now,
        )
        sessionMapper.insert(session)
        return session.toVO()
    }

    @Transactional(readOnly = true)
    override fun getSession(sessionKey: String): ChatSessionVO =
        findSessionOrThrow(sessionKey).toVO()

    @Transactional(readOnly = true)
    override fun listSessionsByDevice(deviceId: Long, page: Int, size: Int): PageResponse<ChatSessionVO> {
        if (deviceMapper.selectById(deviceId) == null) {
            throw BusinessException(ErrorCode.DEVICE_NOT_FOUND, "未找到设备 ID: $deviceId")
        }
        val safePage = page.coerceAtLeast(0)
        val safeSize = size.coerceIn(1, 100)
        val total = sessionMapper.countByDeviceId(deviceId)
        val items = if (total == 0L) {
            emptyList()
        } else {
            sessionMapper.selectPageByDeviceId(deviceId, safePage.toLong() * safeSize, safeSize).map { it.toVO() }
        }
        return PageResponse.of(items, safePage, safeSize, total)
    }

    @Transactional(readOnly = true)
    override fun listMessages(sessionKey: String): List<ChatMessageVO> {
        val session = findSessionOrThrow(sessionKey)
        return messageMapper.selectBySessionIdAsc(requireNotNull(session.id)).map { it.toVO() }
    }

    @Transactional
    override fun sendMessage(sessionKey: String, request: SendMessageRequest): ChatReplyVO {
        val prepared = prepareTurn(sessionKey, request.content)

        val replyText = try {
            llmProvider.streamChat(prepared.llmRequest)
                .collectList()
                .block()
                .orEmpty()
                .joinToString(separator = "")
        } catch (ex: Exception) {
            throw BusinessException(ErrorCode.AI_PROVIDER_ERROR, "AI 流式生成回复失败", ex)
        }

        val now = Instant.now()
        val assistantMsg = ChatMessageEntity(
            sessionId = prepared.sessionId,
            role = MessageRole.ASSISTANT,
            content = replyText,
            createdAt = now,
            updatedAt = now,
        )
        messageMapper.insert(assistantMsg)

        return ChatReplyVO(
            sessionKey = prepared.sessionKey,
            userMessage = prepared.savedUserMsg.toVO(),
            assistantMessage = assistantMsg.toVO(),
        )
    }

    override fun streamMessage(sessionKey: String, request: SendMessageRequest): Flux<String> {
        val prepared = prepareTurn(sessionKey, request.content)
        val accumulated = StringBuilder()

        return llmProvider.streamChat(prepared.llmRequest)
            .doOnNext { delta -> accumulated.append(delta) }
            .doOnComplete {
                val fullReply = accumulated.toString().trim()
                if (fullReply.isNotEmpty()) {
                    Schedulers.boundedElastic().schedule {
                        try {
                            val now = Instant.now()
                            messageMapper.insert(
                                ChatMessageEntity(
                                    sessionId = prepared.sessionId,
                                    role = MessageRole.ASSISTANT,
                                    content = fullReply,
                                    createdAt = now,
                                    updatedAt = now,
                                ),
                            )
                        } catch (ex: Exception) {
                            log.error("Failed to persist assistant stream reply for session={}", sessionKey, ex)
                        }
                    }
                }
            }
            .onErrorMap { ex ->
                if (ex is BusinessException) ex
                else BusinessException(ErrorCode.AI_PROVIDER_ERROR, "大模型 SSE 流式调用失败", ex)
            }
    }

    @Transactional
    override fun deleteSession(sessionKey: String) {
        val session = findSessionOrThrow(sessionKey)
        val sessionId = requireNotNull(session.id)
        messageMapper.deleteBySessionId(sessionId)
        sessionMapper.deleteById(sessionId)
    }

    private fun prepareTurn(sessionKey: String, rawContent: String): PreparedChatTurn {
        val session = findSessionOrThrow(sessionKey)
        val sessionId = requireNotNull(session.id)
        val userContent = rawContent.trim()

        val recentHistory = messageMapper
            .selectRecentBySessionIdDesc(sessionId, properties.ai.maxContextMessages)
            .asReversed()
            .map { LlmMessage(role = it.role.name.lowercase(), content = it.content) }

        val now = Instant.now()
        val savedUserMsg = ChatMessageEntity(
            sessionId = sessionId,
            role = MessageRole.USER,
            content = userContent,
            createdAt = now,
            updatedAt = now,
        )
        messageMapper.insert(savedUserMsg)

        val agent = session.agentId?.let { agentMapper.selectById(it) }
        val llmRequest = LlmChatRequest(
            model = agent?.llmModel ?: properties.ai.llm.defaultModel,
            systemPrompt = agent?.systemPrompt ?: DEFAULT_SYSTEM_PROMPT,
            history = recentHistory,
            userInput = userContent,
            temperature = properties.ai.llm.temperature,
        )

        return PreparedChatTurn(
            sessionId = sessionId,
            sessionKey = session.sessionKey,
            savedUserMsg = savedUserMsg,
            llmRequest = llmRequest,
        )
    }

    private fun findSessionOrThrow(sessionKey: String): ChatSessionEntity =
        sessionMapper.selectBySessionKey(sessionKey)
            ?: throw BusinessException(ErrorCode.SESSION_NOT_FOUND, "未找到会话: $sessionKey")

    private data class PreparedChatTurn(
        val sessionId: Long,
        val sessionKey: String,
        val savedUserMsg: ChatMessageEntity,
        val llmRequest: LlmChatRequest,
    )
}
