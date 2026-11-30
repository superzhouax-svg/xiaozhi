package com.xiaozhi.web.controller

import com.xiaozhi.common.response.ApiResponse
import com.xiaozhi.common.response.PageResponse
import com.xiaozhi.service.AgentService
import com.xiaozhi.service.model.dto.CreateAgentRequest
import com.xiaozhi.service.model.dto.UpdateAgentRequest
import com.xiaozhi.service.model.vo.AgentVO
import jakarta.validation.Valid
import org.springframework.http.HttpStatus
import org.springframework.web.bind.annotation.DeleteMapping
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.PatchMapping
import org.springframework.web.bind.annotation.PathVariable
import org.springframework.web.bind.annotation.PostMapping
import org.springframework.web.bind.annotation.RequestBody
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.RequestParam
import org.springframework.web.bind.annotation.ResponseStatus
import org.springframework.web.bind.annotation.RestController

@RestController
@RequestMapping("/api/v1/agents")
class AgentController(
    private val agentService: AgentService,
) {

    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    fun createAgent(@Valid @RequestBody request: CreateAgentRequest): ApiResponse<AgentVO> =
        ApiResponse.ok(agentService.createAgent(request), "智能体创建成功")

    @GetMapping("/{id}")
    fun getAgent(@PathVariable id: Long): ApiResponse<AgentVO> =
        ApiResponse.ok(agentService.getAgentById(id))

    @GetMapping
    fun listAgents(
        @RequestParam(required = false) enabled: Boolean?,
        @RequestParam(defaultValue = "0") page: Int,
        @RequestParam(defaultValue = "20") size: Int,
    ): ApiResponse<PageResponse<AgentVO>> =
        ApiResponse.ok(agentService.listAgents(enabled, page, size))

    @PatchMapping("/{id}")
    fun updateAgent(
        @PathVariable id: Long,
        @Valid @RequestBody request: UpdateAgentRequest,
    ): ApiResponse<AgentVO> =
        ApiResponse.ok(agentService.updateAgent(id, request), "智能体更新成功")

    @DeleteMapping("/{id}")
    fun deleteAgent(@PathVariable id: Long): ApiResponse<Unit> {
        agentService.deleteAgent(id)
        return ApiResponse.ok(message = "智能体已删除")
    }
}
