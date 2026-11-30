package com.xiaozhi.service.model.vo

import com.xiaozhi.common.enums.DeviceStatus
import java.time.Instant

data class DeviceVO(
    val id: Long,
    val deviceName: String,
    val macAddress: String,
    val boardType: String,
    val firmwareVersion: String,
    val agentId: Long?,
    val status: DeviceStatus,
    val lastSeenAt: Instant?,
    val createdAt: Instant,
    val updatedAt: Instant,
)
