package com.xiaozhi.service.impl

import com.xiaozhi.common.config.XiaozhiProperties
import com.xiaozhi.dao.entity.DeviceEntity
import com.xiaozhi.dao.mapper.DeviceMapper
import com.xiaozhi.service.model.dto.OtaCheckRequest
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.mockito.Mockito.mock
import org.mockito.Mockito.`when`

class OtaServiceImplTest {

    private lateinit var deviceMapper: DeviceMapper
    private lateinit var otaService: OtaServiceImpl

    @BeforeEach
    fun setUp() {
        deviceMapper = mock(DeviceMapper::class.java)
        val properties = XiaozhiProperties(
            websocket = XiaozhiProperties.WebSocketProperties(publicUrl = "ws://localhost:8080/ws/xiaozhi"),
            ota = XiaozhiProperties.OtaProperties(
                latestFirmwareVersion = "1.2.0",
                firmwareDownloadUrl = "https://cdn.example.com/xiaozhi-1.2.0.bin",
                forceUpdate = true,
            ),
        )
        otaService = OtaServiceImpl(deviceMapper, properties)
    }

    @Test
    fun `checkUpdate detects newer firmware and returns activation code for unregistered device`() {
        `when`(deviceMapper.selectByMacAddress("AA:BB:CC:00:00:01")).thenReturn(null)

        val result = otaService.checkUpdate(
            OtaCheckRequest(macAddress = "aa:bb:cc:00:00:01", currentVersion = "1.0.5"),
        )

        assertFalse(result.deviceRegistered)
        assertNotNull(result.activationCode)
        assertEquals(6, result.activationCode?.length)
        assertTrue(result.firmware.hasUpdate)
        assertTrue(result.firmware.forceUpdate)
        assertEquals("https://cdn.example.com/xiaozhi-1.2.0.bin", result.firmware.downloadUrl)
    }

    @Test
    fun `checkUpdate returns no update and null activation code for registered up-to-date device`() {
        val registered = DeviceEntity(id = 10L, deviceName = "小智一号", macAddress = "AA:BB:CC:00:00:02")
        `when`(deviceMapper.selectByMacAddress("AA:BB:CC:00:00:02")).thenReturn(registered)

        val result = otaService.checkUpdate(
            OtaCheckRequest(macAddress = "AA:BB:CC:00:00:02", currentVersion = "1.2.0"),
        )

        assertTrue(result.deviceRegistered)
        assertNull(result.activationCode)
        assertFalse(result.firmware.hasUpdate)
        assertFalse(result.firmware.forceUpdate)
        assertEquals("", result.firmware.downloadUrl)
    }
}
