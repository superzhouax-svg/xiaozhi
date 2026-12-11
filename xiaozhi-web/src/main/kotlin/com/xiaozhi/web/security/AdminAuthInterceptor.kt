package com.xiaozhi.web.security

import com.fasterxml.jackson.databind.ObjectMapper
import com.xiaozhi.common.config.XiaozhiProperties
import com.xiaozhi.common.exception.ErrorCode
import com.xiaozhi.common.response.ApiResponse
import jakarta.servlet.http.HttpServletRequest
import jakarta.servlet.http.HttpServletResponse
import org.springframework.http.MediaType
import org.springframework.stereotype.Component
import org.springframework.web.servlet.HandlerInterceptor
import java.nio.charset.StandardCharsets
import java.security.MessageDigest

/**
 * 管理端 API 鉴权拦截器：
 * - 当 XIAOZHI_ADMIN_API_KEY 为空时放行（方便本地开发与单元测试）
 * - 配置后要求请求携带 X-API-Key 或 Authorization: Bearer <key>
 */
@Component
class AdminAuthInterceptor(
    private val properties: XiaozhiProperties,
    private val objectMapper: ObjectMapper,
) : HandlerInterceptor {

    override fun preHandle(request: HttpServletRequest, response: HttpServletResponse, handler: Any): Boolean {
        if (request.method.equals("OPTIONS", ignoreCase = true)) return true

        val configuredKey = properties.security.adminApiKey
        if (configuredKey.isBlank()) return true

        val provided = request.getHeader("X-API-Key")?.takeIf { it.isNotBlank() }
            ?: request.getHeader("Authorization")
                ?.takeIf { it.startsWith("Bearer ", ignoreCase = true) }
                ?.substring(7)
                ?.trim()

        if (provided != null && constantTimeEquals(configuredKey, provided)) {
            return true
        }

        response.status = ErrorCode.UNAUTHORIZED.httpStatus.value()
        response.characterEncoding = StandardCharsets.UTF_8.name()
        response.contentType = MediaType.APPLICATION_JSON_VALUE
        response.writer.write(objectMapper.writeValueAsString(ApiResponse.fail(ErrorCode.UNAUTHORIZED, "无效的管理端 API Key")))
        return false
    }

    private fun constantTimeEquals(a: String, b: String): Boolean =
        MessageDigest.isEqual(a.toByteArray(StandardCharsets.UTF_8), b.toByteArray(StandardCharsets.UTF_8))
}
