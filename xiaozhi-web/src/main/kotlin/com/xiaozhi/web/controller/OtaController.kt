package com.xiaozhi.web.controller

import com.fasterxml.jackson.databind.JsonNode
import com.xiaozhi.common.response.ApiResponse
import com.xiaozhi.service.OtaService
import com.xiaozhi.service.model.dto.OtaCheckRequest
import com.xiaozhi.service.model.vo.OtaCheckVO
import com.xiaozhi.service.protocol.OfficialOtaActivation
import com.xiaozhi.service.protocol.OfficialOtaFirmware
import com.xiaozhi.service.protocol.OfficialOtaResponse
import com.xiaozhi.service.protocol.OfficialOtaServerTime
import com.xiaozhi.service.protocol.OfficialOtaWebSocket
import com.xiaozhi.web.security.DeviceTokenService
import jakarta.validation.Valid
import org.springframework.web.bind.annotation.PostMapping
import org.springframework.web.bind.annotation.RequestBody
import org.springframework.web.bind.annotation.RequestHeader
import org.springframework.web.bind.annotation.RestController

@RestController
class OtaController(
    private val otaService: OtaService,
    private val deviceTokenService: DeviceTokenService,
) {

    @PostMapping("/api/v1/ota/check")
    fun checkUpdate(@Valid @RequestBody request: OtaCheckRequest): ApiResponse<OtaCheckVO> =
        ApiResponse.ok(otaService.checkUpdate(request))

    /**
     * xiaozhi-esp32 官方固件与 py-xiaozhi / open-xiaozhi-client 标准 OTA 接入端点
     */
    @PostMapping("/ota")
    fun officialOtaHandshake(
        @RequestHeader(name = "Device-Id", required = false) deviceIdHeader: String?,
        @RequestBody(required = false) body: JsonNode?,
    ): OfficialOtaResponse {
        val macAddress = deviceIdHeader?.takeIf { it.isNotBlank() }
            ?: body?.path("mac_address")?.asText("")?.takeIf { it.isNotBlank() }
            ?: body?.path("macAddress")?.asText("")?.takeIf { it.isNotBlank() }
            ?: "00:00:00:00:00:00"

        val boardType = body?.path("board")?.path("type")?.asText("")?.takeIf { it.isNotBlank() }
            ?: body?.path("boardType")?.asText("")?.takeIf { it.isNotBlank() }
            ?: "esp32-s3"

        val currentVersion = body?.path("application")?.path("version")?.asText("")?.takeIf { it.isNotBlank() }
            ?: body?.path("currentVersion")?.asText("")?.takeIf { it.isNotBlank() }
            ?: "1.0.0"

        val result = otaService.checkUpdate(
            OtaCheckRequest(
                macAddress = macAddress,
                boardType = boardType,
                currentVersion = currentVersion,
            ),
        )

        val wsToken = deviceTokenService.issueToken(macAddress)

        return OfficialOtaResponse(
            websocket = OfficialOtaWebSocket(url = result.websocketUrl, token = wsToken),
            firmware = OfficialOtaFirmware(
                version = result.firmware.latestVersion,
                url = result.firmware.downloadUrl,
                force = if (result.firmware.forceUpdate) 1 else 0,
            ),
            serverTime = OfficialOtaServerTime(timestamp = result.serverTime),
            activation = result.activationCode?.let { code ->
                OfficialOtaActivation(code = code, message = "请在控制台输入激活码 $code 绑定设备")
            },
        )
    }
}
