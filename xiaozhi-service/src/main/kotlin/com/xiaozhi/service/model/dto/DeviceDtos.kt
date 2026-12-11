package com.xiaozhi.service.model.dto

import com.xiaozhi.common.enums.DeviceStatus
import jakarta.validation.constraints.NotBlank
import jakarta.validation.constraints.Size

data class CreateDeviceRequest(
    @field:NotBlank(message = "设备名称不能为空")
    @field:Size(max = 64, message = "设备名称长度不能超过 64")
    val deviceName: String,

    @field:NotBlank(message = "MAC 地址不能为空")
    @field:Size(max = 64, message = "MAC 地址长度不能超过 64")
    val macAddress: String,

    @field:Size(max = 64, message = "主板型号长度不能超过 64")
    val boardType: String = "esp32-s3",

    @field:Size(max = 32, message = "固件版本长度不能超过 32")
    val firmwareVersion: String = "1.0.0",

    val agentId: Long? = null,
)

data class UpdateDeviceRequest(
    @field:Size(max = 64, message = "设备名称长度不能超过 64")
    val deviceName: String? = null,

    @field:Size(max = 32, message = "固件版本长度不能超过 32")
    val firmwareVersion: String? = null,

    val agentId: Long? = null,

    val status: DeviceStatus? = null,
)

data class DeviceHeartbeatRequest(
    @field:Size(max = 32, message = "固件版本长度不能超过 32")
    val firmwareVersion: String? = null,
)

data class ActivateDeviceRequest(
    @field:NotBlank(message = "激活码不能为空")
    @field:Size(min = 6, max = 6, message = "激活码必须为 6 位数字")
    val activationCode: String,

    @field:NotBlank(message = "设备名称不能为空")
    @field:Size(max = 64, message = "设备名称长度不能超过 64")
    val deviceName: String,

    val agentId: Long? = null,
)
