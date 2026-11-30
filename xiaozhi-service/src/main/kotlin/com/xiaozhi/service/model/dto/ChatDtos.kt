package com.xiaozhi.service.model.dto

import jakarta.validation.constraints.NotBlank
import jakarta.validation.constraints.NotNull
import jakarta.validation.constraints.Size

data class CreateSessionRequest(
    @field:NotNull(message = "设备 ID 不能为空")
    val deviceId: Long,

    val agentId: Long? = null,

    @field:Size(max = 128, message = "会话标题长度不能超过 128")
    val title: String? = null,
)

data class SendMessageRequest(
    @field:NotBlank(message = "消息内容不能为空")
    @field:Size(max = 4000, message = "消息内容长度不能超过 4000")
    val content: String,
)
