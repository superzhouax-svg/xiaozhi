package com.xiaozhi.service.model.dto

import jakarta.validation.constraints.NotBlank
import jakarta.validation.constraints.Size

data class OtaCheckRequest(
    @field:NotBlank(message = "MAC 地址不能为空")
    @field:Size(max = 64, message = "MAC 地址长度不能超过 64")
    val macAddress: String,

    @field:Size(max = 64, message = "主板型号长度不能超过 64")
    val boardType: String = "esp32-s3",

    @field:NotBlank(message = "当前固件版本不能为空")
    @field:Size(max = 32, message = "固件版本长度不能超过 32")
    val currentVersion: String,
)
