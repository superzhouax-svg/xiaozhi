package com.xiaozhi.web.controller

import com.xiaozhi.common.response.ApiResponse
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.RestController
import java.time.Instant

@RestController
@RequestMapping("/api/v1/health")
class HealthController {

    @GetMapping
    fun health(): ApiResponse<Map<String, Any>> =
        ApiResponse.ok(
            mapOf(
                "service" to "xiaozhi-backend",
                "status" to "UP",
                "serverTime" to Instant.now().toEpochMilli(),
            ),
        )
}
