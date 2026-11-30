package com.xiaozhi.service.converter

import com.xiaozhi.dao.entity.AgentEntity
import com.xiaozhi.dao.entity.ChatMessageEntity
import com.xiaozhi.dao.entity.ChatSessionEntity
import com.xiaozhi.dao.entity.DeviceEntity
import com.xiaozhi.service.model.vo.AgentVO
import com.xiaozhi.service.model.vo.ChatMessageVO
import com.xiaozhi.service.model.vo.ChatSessionVO
import com.xiaozhi.service.model.vo.DeviceVO

/**
 * 内部对象转换器：将 DAO 层 Entity 转换为 Service 层对外暴露的 VO，避免实体对象向上渗透到 Web 层
 */
internal fun DeviceEntity.toVO(): DeviceVO = DeviceVO(
    id = requireNotNull(id) { "Device id must not be null" },
    deviceName = deviceName,
    macAddress = macAddress,
    boardType = boardType,
    firmwareVersion = firmwareVersion,
    agentId = agentId,
    status = status,
    lastSeenAt = lastSeenAt,
    createdAt = createdAt,
    updatedAt = updatedAt,
)

internal fun AgentEntity.toVO(): AgentVO = AgentVO(
    id = requireNotNull(id) { "Agent id must not be null" },
    name = name,
    description = description,
    systemPrompt = systemPrompt,
    llmModel = llmModel,
    ttsVoice = ttsVoice,
    asrModel = asrModel,
    enabled = enabled,
    createdAt = createdAt,
    updatedAt = updatedAt,
)

internal fun ChatSessionEntity.toVO(): ChatSessionVO = ChatSessionVO(
    id = requireNotNull(id) { "ChatSession id must not be null" },
    sessionKey = sessionKey,
    deviceId = deviceId,
    agentId = agentId,
    title = title,
    createdAt = createdAt,
    updatedAt = updatedAt,
)

internal fun ChatMessageEntity.toVO(): ChatMessageVO = ChatMessageVO(
    id = requireNotNull(id) { "ChatMessage id must not be null" },
    sessionId = sessionId,
    role = role,
    content = content,
    createdAt = createdAt,
)
