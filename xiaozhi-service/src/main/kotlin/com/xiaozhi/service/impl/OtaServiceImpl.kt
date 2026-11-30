package com.xiaozhi.service.impl

import com.xiaozhi.common.config.XiaozhiProperties
import com.xiaozhi.dao.mapper.DeviceMapper
import com.xiaozhi.service.OtaService
import com.xiaozhi.service.model.dto.OtaCheckRequest
import com.xiaozhi.service.model.vo.FirmwareInfoVO
import com.xiaozhi.service.model.vo.OtaCheckVO
import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional
import java.time.Instant
import kotlin.math.abs

@Service
class OtaServiceImpl(
    private val deviceMapper: DeviceMapper,
    private val properties: XiaozhiProperties,
) : OtaService {

    @Transactional(readOnly = true)
    override fun checkUpdate(request: OtaCheckRequest): OtaCheckVO {
        val normalizedMac = request.macAddress.trim().uppercase()
        val device = deviceMapper.selectByMacAddress(normalizedMac)
        val latestVersion = properties.ota.latestFirmwareVersion
        val hasUpdate = compareSemVer(request.currentVersion.trim(), latestVersion) < 0

        val activationCode = if (device == null) generateActivationCode(normalizedMac) else null

        return OtaCheckVO(
            serverTime = Instant.now().toEpochMilli(),
            websocketUrl = properties.websocket.publicUrl,
            firmware = FirmwareInfoVO(
                currentVersion = request.currentVersion.trim(),
                latestVersion = latestVersion,
                hasUpdate = hasUpdate,
                forceUpdate = hasUpdate && properties.ota.forceUpdate,
                downloadUrl = if (hasUpdate) properties.ota.firmwareDownloadUrl else "",
            ),
            deviceRegistered = device != null,
            activationCode = activationCode,
        )
    }

    internal fun compareSemVer(current: String, latest: String): Int {
        val currentParts = current.removePrefix("v").split(".").map { it.toIntOrNull() ?: 0 }
        val latestParts = latest.removePrefix("v").split(".").map { it.toIntOrNull() ?: 0 }
        val maxLen = maxOf(currentParts.size, latestParts.size)
        for (i in 0 until maxLen) {
            val a = currentParts.getOrElse(i) { 0 }
            val b = latestParts.getOrElse(i) { 0 }
            if (a != b) return a.compareTo(b)
        }
        return 0
    }

    private fun generateActivationCode(macAddress: String): String {
        val numeric = abs(macAddress.hashCode().toLong()) % 1_000_000L
        return numeric.toString().padStart(6, '0')
    }
}
