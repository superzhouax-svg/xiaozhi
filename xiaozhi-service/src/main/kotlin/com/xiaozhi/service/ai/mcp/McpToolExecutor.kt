package com.xiaozhi.service.ai.mcp

import com.xiaozhi.service.protocol.McpToolCall

/**
 * MCP 工具执行抽象层（支持防冷场垫话与副作用操作二次确认）
 */
interface McpToolExecutor {
    suspend fun execute(toolCall: McpToolCall): String
}
