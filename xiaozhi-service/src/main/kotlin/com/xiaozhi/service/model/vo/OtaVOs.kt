package com.xiaozhi.service.model.vo

data class OtaCheckVO(
    val serverTime: Long,
    val websocketUrl: String,
    val firmware: FirmwareInfoVO,
    val deviceRegistered: Boolean,
    val activationCode: String?,
)

data class FirmwareInfoVO(
    val currentVersion: String,
    val latestVersion: String,
    val hasUpdate: Boolean,
    val forceUpdate: Boolean,
    val downloadUrl: String,
)
