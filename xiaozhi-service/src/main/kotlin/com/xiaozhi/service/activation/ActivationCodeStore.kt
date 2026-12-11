package com.xiaozhi.service.activation

import org.springframework.stereotype.Component
import java.time.Duration
import java.time.Instant
import java.util.concurrent.ConcurrentHashMap
import kotlin.math.abs

data class ActivationTicket(
    val code: String,
    val macAddress: String,
    val boardType: String,
    val firmwareVersion: String,
    val expiresAt: Instant,
)

/**
 * 6 位设备激活码临时票据存储（默认 10 分钟过期）：
 * /ota 下发激活码 -> 用户在控制台输入激活码 -> POST /api/v1/devices/activate 完成设备认领注册。
 */
@Component
class ActivationCodeStore {

    private val tickets = ConcurrentHashMap<String, ActivationTicket>()
    private val ttl = Duration.ofMinutes(10)

    fun issue(macAddress: String, boardType: String, firmwareVersion: String): String {
        val normalizedMac = macAddress.trim().uppercase()
        val numeric = abs(normalizedMac.hashCode().toLong()) % 1_000_000L
        val code = numeric.toString().padStart(6, '0')
        val ticket = ActivationTicket(
            code = code,
            macAddress = normalizedMac,
            boardType = boardType.ifBlank { "esp32-s3" },
            firmwareVersion = firmwareVersion.ifBlank { "1.0.0" },
            expiresAt = Instant.now().plus(ttl),
        )
        tickets[code] = ticket
        return code
    }

    fun consume(code: String): ActivationTicket? {
        val cleaned = code.trim()
        val ticket = tickets.remove(cleaned) ?: return null
        return if (Instant.now().isAfter(ticket.expiresAt)) null else ticket
    }
}
