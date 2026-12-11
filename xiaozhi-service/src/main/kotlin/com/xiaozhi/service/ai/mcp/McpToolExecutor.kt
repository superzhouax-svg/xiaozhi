package com.xiaozhi.service.ai.mcp

import com.xiaozhi.service.ai.llm.LlmToolDefinition
import com.xiaozhi.service.protocol.McpToolCall

/**
 * MCP 工具执行抽象层（提供内置工具清单、防冷场垫话与副作用操作二次确认）
 */
interface McpToolExecutor {
    fun availableTools(): List<LlmToolDefinition> = emptyList()
    suspend fun execute(toolCall: McpToolCall): String
}
