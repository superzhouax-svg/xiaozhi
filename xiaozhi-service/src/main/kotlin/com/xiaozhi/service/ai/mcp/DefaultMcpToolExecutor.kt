package com.xiaozhi.service.ai.mcp

import com.xiaozhi.service.protocol.McpToolCall
import org.slf4j.LoggerFactory
import org.springframework.stereotype.Component

/**
 * 默认 MCP 工具占位执行器（后续接入真实 ESP32 JSON-RPC 2.0 MCP 工具路由时替换实现）
 */
@Component
class DefaultMcpToolExecutor : McpToolExecutor {

    private val log = LoggerFactory.getLogger(javaClass)

    override suspend fun execute(toolCall: McpToolCall): String {
        log.info("Executing MCP tool: name={}, callId={}, args={}", toolCall.toolName, toolCall.callId, toolCall.arguments)
        return "工具 ${toolCall.toolName} 已执行完成。"
    }
}
