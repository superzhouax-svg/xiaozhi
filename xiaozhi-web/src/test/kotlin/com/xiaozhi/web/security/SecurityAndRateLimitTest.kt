package com.xiaozhi.web.security

import com.xiaozhi.common.config.XiaozhiProperties
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test

class SecurityAndRateLimitTest {

    @Test
    fun `DeviceTokenService issues and verifies HMAC-SHA256 device tokens`() {
        val props = XiaozhiProperties(
            security = XiaozhiProperties.SecurityProperties(wsTokenSecret = "super-secret-key"),
        )
        val service = DeviceTokenService(props)

        val token = service.issueToken("aa:bb:cc:11:22:33")
        assertTrue(token.isNotBlank())
        assertTrue(service.verifyToken(token, "AA:BB:CC:11:22:33"))
        assertFalse(service.verifyToken(token, "FF:FF:FF:00:00:00"))
        assertFalse(service.verifyToken("${token}tampered", "AA:BB:CC:11:22:33"))
        assertFalse(service.verifyToken(null, "AA:BB:CC:11:22:33"))
    }

    @Test
    fun `DeviceRateLimiter enforces concurrent sessions and per-minute turns`() {
        val props = XiaozhiProperties(
            security = XiaozhiProperties.SecurityProperties(
                maxConcurrentSessionsPerDevice = 2,
                maxTurnsPerMinutePerDevice = 3,
            ),
        )
        val limiter = DeviceRateLimiter(props)

        assertTrue(limiter.tryAcquireSession("DEV-1"))
        assertTrue(limiter.tryAcquireSession("DEV-1"))
        assertFalse(limiter.tryAcquireSession("DEV-1"))
        limiter.releaseSession("DEV-1")
        assertTrue(limiter.tryAcquireSession("DEV-1"))

        val baseTime = 1_700_000_000_000L
        assertTrue(limiter.tryConsumeTurn("DEV-1", baseTime))
        assertTrue(limiter.tryConsumeTurn("DEV-1", baseTime + 1000))
        assertTrue(limiter.tryConsumeTurn("DEV-1", baseTime + 2000))
        assertFalse(limiter.tryConsumeTurn("DEV-1", baseTime + 3000))
        // 超过 60 秒滑动窗口后恢复放行
        assertTrue(limiter.tryConsumeTurn("DEV-1", baseTime + 61_000))
    }
}
