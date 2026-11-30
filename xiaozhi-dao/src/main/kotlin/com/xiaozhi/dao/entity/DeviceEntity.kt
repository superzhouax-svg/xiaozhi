package com.xiaozhi.dao.entity

import com.xiaozhi.common.enums.DeviceStatus
import java.time.Instant

/**
 * 小智设备数据表实体 (xz_device)
 */
data class DeviceEntity(
    var id: Long? = null,
    var deviceName: String = "",
    var macAddress: String = "",
    var boardType: String = "esp32-s3",
    var firmwareVersion: String = "1.0.0",
    var agentId: Long? = null,
    var status: DeviceStatus = DeviceStatus.INACTIVE,
    var lastSeenAt: Instant? = null,
    var createdAt: Instant = Instant.now(),
    var updatedAt: Instant = Instant.now(),
)
