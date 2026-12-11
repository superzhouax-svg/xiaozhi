package com.xiaozhi.web.security

import com.xiaozhi.common.config.XiaozhiProperties
import org.springframework.stereotype.Component
import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.time.Instant
import java.util.Base64
import javax.crypto.Mac
import javax.crypto.spec.SecretKeySpec

/**
 * 无状态设备连接令牌服务（HMAC-SHA256）：
 * - 当未配置 XIAOZHI_WS_TOKEN_SECRET 时处于开发放行模式，不阻塞本地调试
 * - 配置后，/ota 自动签发短期 Token，/ws/xiaozhi 握手强制校验签名、有效期与设备身份
 */
@Component
class DeviceTokenService(
    private val properties: XiaozhiProperties,
) {

    fun isEnabled(): Boolean = properties.security.wsTokenSecret.isNotBlank()

    fun issueToken(macAddress: String): String {
        val secret = properties.security.wsTokenSecret
        if (secret.isBlank()) return ""

        val normalizedMac = macAddress.trim().uppercase()
        val expiresAt = Instant.now().epochSecond + properties.security.wsTokenTtlHours.coerceAtLeast(1) * 3600L
        val payload = "$normalizedMac|$expiresAt"
        val encodedPayload = Base64.getUrlEncoder().withoutPadding()
            .encodeToString(payload.toByteArray(StandardCharsets.UTF_8))
        val signature = sign(encodedPayload, secret)
        return "$encodedPayload.$signature"
    }

    fun verifyToken(token: String?, expectedMac: String? = null): Boolean {
        val secret = properties.security.wsTokenSecret
        if (secret.isBlank()) return true
        if (token.isNullOrBlank()) return false

        val parts = token.trim().split(".")
        if (parts.size != 2) return false

        val expectedSig = sign(parts[0], secret)
        if (!constantTimeEquals(expectedSig, parts[1])) return false

        val decoded = try {
            String(Base64.getUrlDecoder().decode(parts[0]), StandardCharsets.UTF_8)
        } catch (_: Exception) {
            return false
        }

        val fields = decoded.split("|")
        if (fields.size != 2) return false
        val tokenMac = fields[0]
        val expiresAt = fields[1].toLongOrNull() ?: return false
        if (Instant.now().epochSecond > expiresAt) return false

        if (!expectedMac.isNullOrBlank() && tokenMac != expectedMac.trim().uppercase()) {
            return false
        }
        return true
    }

    private fun sign(data: String, secret: String): String {
        val mac = Mac.getInstance("HmacSHA256")
        mac.init(SecretKeySpec(secret.toByteArray(StandardCharsets.UTF_8), "HmacSHA256"))
        val digest = mac.doFinal(data.toByteArray(StandardCharsets.UTF_8))
        return Base64.getUrlEncoder().withoutPadding().encodeToString(digest)
    }

    private fun constantTimeEquals(a: String, b: String): Boolean =
        MessageDigest.isEqual(
            a.toByteArray(StandardCharsets.UTF_8),
            b.toByteArray(StandardCharsets.UTF_8),
        )
}
