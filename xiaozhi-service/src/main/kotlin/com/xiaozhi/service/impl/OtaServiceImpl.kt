package com.xiaozhi.service.impl

import com.xiaozhi.common.config.XiaozhiProperties
import com.xiaozhi.dao.mapper.DeviceMapper
import com.xiaozhi.service.OtaService
import com.xiaozhi.service.activation.ActivationCodeStore
import com.xiaozhi.service.model.dto.OtaCheckRequest
import com.xiaozhi.service.model.vo.FirmwareInfoVO
import com.xiaozhi.service.model.vo.OtaCheckVO
import org.slf4j.LoggerFactory
import org.springframework.stereotype.Service
import java.time.Instant
import java.util.concurrent.atomic.AtomicLong

@Service
class OtaServiceImpl(
    private val deviceMapper: DeviceMapper,
    private val properties: XiaozhiProperties,
    private val activationCodeStore: ActivationCodeStore = ActivationCodeStore(),
) : OtaService {

    private val log = LoggerFactory.getLogger(javaClass)
    private val dbBackoffUntilNanos = AtomicLong(0L)

    companion object {
        private const val DB_BACKOFF_NANOS = 30_000_000_000L // 数据库离线时 30s 内快速降级，避免反复等待连接超时
    }

    override fun checkUpdate(request: OtaCheckRequest): OtaCheckVO {
        val normalizedMac = request.macAddress.trim().uppercase()
        val device = queryDeviceSafely(normalizedMac)
        val latestVersion = properties.ota.latestFirmwareVersion
        val hasUpdate = compareSemVer(request.currentVersion.trim(), latestVersion) < 0

        val activationCode = if (device == null) {
            activationCodeStore.issue(normalizedMac, request.boardType, request.currentVersion.trim())
        } else {
            null
        }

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

    private fun queryDeviceSafely(normalizedMac: String) =
        if (System.nanoTime() < dbBackoffUntilNanos.get()) {
            null
        } else {
            try {
                deviceMapper.selectByMacAddress(normalizedMac)
            } catch (ex: Exception) {
                dbBackoffUntilNanos.set(System.nanoTime() + DB_BACKOFF_NANOS)
                log.warn("Database unavailable during OTA check; falling back to activation mode for 30s: {}", ex.message)
                null
            }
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
}
