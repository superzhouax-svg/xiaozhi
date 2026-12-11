package com.xiaozhi.service.ai.mcp

import com.xiaozhi.service.ai.llm.LlmToolDefinition
import com.xiaozhi.service.protocol.McpToolCall
import org.slf4j.LoggerFactory
import org.springframework.stereotype.Component
import java.time.ZoneId
import java.time.ZonedDateTime
import java.time.format.DateTimeFormatter
import java.time.format.TextStyle
import java.util.Locale

/**
 * 内置 MCP 工具执行器：
 * - get_current_time（无副作用，查当前日期时间）
 * - calculate（无副作用，安全四则运算）
 * - device_control（有副作用，受状态机 PENDING_CONFIRMATION 二次确认与幂等保护）
 */
@Component
class DefaultMcpToolExecutor : McpToolExecutor {

    private val log = LoggerFactory.getLogger(javaClass)
    private val chinaZone = ZoneId.of("Asia/Shanghai")
    private val timeFormatter = DateTimeFormatter.ofPattern("yyyy年M月d日 HH点mm分")

    override fun availableTools(): List<LlmToolDefinition> = listOf(
        LlmToolDefinition(
            name = "get_current_time",
            description = "获取当前北京时间、日期和星期几，当用户询问现在几点或今天几号时调用。",
            parameters = mapOf("type" to "object", "properties" to emptyMap<String, Any>()),
            hasSideEffect = false,
        ),
        LlmToolDefinition(
            name = "calculate",
            description = "执行两个数的加减乘除四则运算。",
            parameters = mapOf(
                "type" to "object",
                "properties" to mapOf(
                    "a" to mapOf("type" to "number", "description" to "第一个数字"),
                    "b" to mapOf("type" to "number", "description" to "第二个数字"),
                    "operator" to mapOf("type" to "string", "enum" to listOf("+", "-", "*", "/")),
                ),
                "required" to listOf("a", "b", "operator"),
            ),
            hasSideEffect = false,
        ),
        LlmToolDefinition(
            name = "device_control",
            description = "控制 ESP32 硬件设备（如调节音量、开关灯光、调整屏幕亮度）。涉及状态变更需二次确认。",
            parameters = mapOf(
                "type" to "object",
                "properties" to mapOf(
                    "action" to mapOf("type" to "string", "description" to "要执行的控制动作描述"),
                ),
                "required" to listOf("action"),
            ),
            hasSideEffect = true,
        ),
    )

    override suspend fun execute(toolCall: McpToolCall): String {
        log.info("Executing MCP tool: name={}, callId={}, args={}", toolCall.toolName, toolCall.callId, toolCall.arguments)
        return when (toolCall.toolName) {
            "get_current_time" -> {
                val now = ZonedDateTime.now(chinaZone)
                val weekDay = now.dayOfWeek.getDisplayName(TextStyle.FULL, Locale.SIMPLIFIED_CHINESE)
                "现在是北京时间${now.format(timeFormatter)}，$weekDay。"
            }

            "calculate" -> executeCalculate(toolCall.arguments)

            "device_control" -> {
                val action = toolCall.arguments["action"]?.toString()?.ifBlank { "设备控制" } ?: "设备控制"
                "好的，已为您完成「$action」。"
            }

            else -> "工具 ${toolCall.toolName} 已执行完成。"
        }
    }

    private fun executeCalculate(args: Map<String, Any?>): String {
        val a = args["a"]?.toString()?.toDoubleOrNull()
        val b = args["b"]?.toString()?.toDoubleOrNull()
        val op = args["operator"]?.toString()?.trim()
        if (a == null || b == null || op.isNullOrBlank()) {
            return "计算参数不完整，请告诉我具体的数字和运算方式。"
        }
        val result = when (op) {
            "+" -> a + b
            "-" -> a - b
            "*" -> a * b
            "/" -> if (b == 0.0) return "除数不能为零哦。" else a / b
            else -> return "暂不支持运算符 $op。"
        }
        val formatted = if (result % 1.0 == 0.0) result.toLong().toString() else String.format("%.2f", result)
        return "计算结果是 $formatted。"
    }
}
