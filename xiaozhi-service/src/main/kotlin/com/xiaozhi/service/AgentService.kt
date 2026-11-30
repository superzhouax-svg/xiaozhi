package com.xiaozhi.service

import com.xiaozhi.common.response.PageResponse
import com.xiaozhi.service.model.dto.CreateAgentRequest
import com.xiaozhi.service.model.dto.UpdateAgentRequest
import com.xiaozhi.service.model.vo.AgentVO

interface AgentService {
    fun createAgent(request: CreateAgentRequest): AgentVO
    fun getAgentById(id: Long): AgentVO
    fun listAgents(enabled: Boolean?, page: Int, size: Int): PageResponse<AgentVO>
    fun updateAgent(id: Long, request: UpdateAgentRequest): AgentVO
    fun deleteAgent(id: Long)
}
