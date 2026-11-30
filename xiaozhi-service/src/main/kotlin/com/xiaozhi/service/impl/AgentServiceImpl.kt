package com.xiaozhi.service.impl

import com.xiaozhi.common.config.XiaozhiProperties
import com.xiaozhi.common.exception.BusinessException
import com.xiaozhi.common.exception.ErrorCode
import com.xiaozhi.common.response.PageResponse
import com.xiaozhi.dao.entity.AgentEntity
import com.xiaozhi.dao.mapper.AgentMapper
import com.xiaozhi.service.AgentService
import com.xiaozhi.service.converter.toVO
import com.xiaozhi.service.model.dto.CreateAgentRequest
import com.xiaozhi.service.model.dto.UpdateAgentRequest
import com.xiaozhi.service.model.vo.AgentVO
import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional
import java.time.Instant

@Service
class AgentServiceImpl(
    private val agentMapper: AgentMapper,
    private val properties: XiaozhiProperties,
) : AgentService {

    @Transactional
    override fun createAgent(request: CreateAgentRequest): AgentVO {
        val name = request.name.trim()
        if (agentMapper.countByName(name) > 0) {
            throw BusinessException(ErrorCode.AGENT_NAME_EXISTS, "智能体名称已存在: $name")
        }

        val now = Instant.now()
        val entity = AgentEntity(
            name = name,
            description = request.description.trim(),
            systemPrompt = request.systemPrompt.trim(),
            llmModel = request.llmModel?.takeIf { it.isNotBlank() }?.trim() ?: properties.ai.llm.defaultModel,
            ttsVoice = request.ttsVoice?.takeIf { it.isNotBlank() }?.trim() ?: properties.ai.tts.defaultVoice,
            asrModel = request.asrModel?.takeIf { it.isNotBlank() }?.trim() ?: properties.ai.asr.defaultModel,
            enabled = true,
            createdAt = now,
            updatedAt = now,
        )
        agentMapper.insert(entity)
        return entity.toVO()
    }

    @Transactional(readOnly = true)
    override fun getAgentById(id: Long): AgentVO =
        findAgentOrThrow(id).toVO()

    @Transactional(readOnly = true)
    override fun listAgents(enabled: Boolean?, page: Int, size: Int): PageResponse<AgentVO> {
        val safePage = page.coerceAtLeast(0)
        val safeSize = size.coerceIn(1, 100)
        val total = agentMapper.countByEnabled(enabled)
        val items = if (total == 0L) {
            emptyList()
        } else {
            agentMapper.selectPage(enabled, safePage.toLong() * safeSize, safeSize).map { it.toVO() }
        }
        return PageResponse.of(items, safePage, safeSize, total)
    }

    @Transactional
    override fun updateAgent(id: Long, request: UpdateAgentRequest): AgentVO {
        val agent = findAgentOrThrow(id)

        request.name?.takeIf { it.isNotBlank() }?.trim()?.let { newName ->
            if (newName != agent.name && agentMapper.countByName(newName) > 0) {
                throw BusinessException(ErrorCode.AGENT_NAME_EXISTS, "智能体名称已存在: $newName")
            }
            agent.name = newName
        }
        request.description?.let { agent.description = it.trim() }
        request.systemPrompt?.takeIf { it.isNotBlank() }?.let { agent.systemPrompt = it.trim() }
        request.llmModel?.takeIf { it.isNotBlank() }?.let { agent.llmModel = it.trim() }
        request.ttsVoice?.takeIf { it.isNotBlank() }?.let { agent.ttsVoice = it.trim() }
        request.asrModel?.takeIf { it.isNotBlank() }?.let { agent.asrModel = it.trim() }
        request.enabled?.let { agent.enabled = it }
        agent.updatedAt = Instant.now()

        agentMapper.update(agent)
        return agent.toVO()
    }

    @Transactional
    override fun deleteAgent(id: Long) {
        val agent = findAgentOrThrow(id)
        agentMapper.deleteById(requireNotNull(agent.id))
    }

    private fun findAgentOrThrow(id: Long): AgentEntity =
        agentMapper.selectById(id)
            ?: throw BusinessException(ErrorCode.AGENT_NOT_FOUND, "未找到智能体 ID: $id")
}
