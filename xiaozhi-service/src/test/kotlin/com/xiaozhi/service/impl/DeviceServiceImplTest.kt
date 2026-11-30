package com.xiaozhi.service.impl

import com.xiaozhi.common.enums.DeviceStatus
import com.xiaozhi.common.exception.BusinessException
import com.xiaozhi.common.exception.ErrorCode
import com.xiaozhi.dao.entity.DeviceEntity
import com.xiaozhi.dao.mapper.AgentMapper
import com.xiaozhi.dao.mapper.DeviceMapper
import com.xiaozhi.service.model.dto.CreateDeviceRequest
import com.xiaozhi.service.model.dto.DeviceHeartbeatRequest
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.mockito.ArgumentMatchers
import org.mockito.Mockito.mock
import org.mockito.Mockito.`when`

class DeviceServiceImplTest {

    private lateinit var deviceMapper: DeviceMapper
    private lateinit var agentMapper: AgentMapper
    private lateinit var deviceService: DeviceServiceImpl

    @BeforeEach
    fun setUp() {
        deviceMapper = mock(DeviceMapper::class.java)
        agentMapper = mock(AgentMapper::class.java)
        deviceService = DeviceServiceImpl(deviceMapper, agentMapper)
    }

    @Test
    fun `registerDevice normalizes mac address and persists device`() {
        `when`(deviceMapper.countByMacAddress("AA:BB:CC:DD:EE:FF")).thenReturn(0L)
        `when`(deviceMapper.insert(anyDevice())).thenAnswer { invocation ->
            val entity = invocation.getArgument<DeviceEntity>(0)
            entity.id = 1L
            1
        }

        val result = deviceService.registerDevice(
            CreateDeviceRequest(deviceName = "客厅小智", macAddress = " aa:bb:cc:dd:ee:ff "),
        )

        assertEquals(1L, result.id)
        assertEquals("AA:BB:CC:DD:EE:FF", result.macAddress)
        assertEquals(DeviceStatus.INACTIVE, result.status)
    }

    @Test
    fun `registerDevice rejects duplicate mac address`() {
        `when`(deviceMapper.countByMacAddress("AA:BB:CC:DD:EE:FF")).thenReturn(1L)

        val ex = assertThrows(BusinessException::class.java) {
            deviceService.registerDevice(
                CreateDeviceRequest(deviceName = "客厅小智", macAddress = "aa:bb:cc:dd:ee:ff"),
            )
        }

        assertEquals(ErrorCode.DEVICE_ALREADY_EXISTS, ex.errorCode)
    }

    @Test
    fun `heartbeat transitions device to online and updates lastSeenAt`() {
        val existing = DeviceEntity(
            id = 2L,
            deviceName = "桌面小智",
            macAddress = "11:22:33:44:55:66",
            status = DeviceStatus.INACTIVE,
        )

        `when`(deviceMapper.selectByMacAddress("11:22:33:44:55:66")).thenReturn(existing)
        `when`(deviceMapper.update(anyDevice())).thenReturn(1)

        val updated = deviceService.heartbeat("11:22:33:44:55:66", DeviceHeartbeatRequest(firmwareVersion = "1.1.0"))

        assertEquals(DeviceStatus.ONLINE, updated.status)
        assertEquals("1.1.0", updated.firmwareVersion)
        assertNotNull(updated.lastSeenAt)
    }

    @Test
    fun `heartbeat throws when device is disabled`() {
        val disabled = DeviceEntity(
            id = 3L,
            deviceName = "禁用设备",
            macAddress = "11:22:33:44:55:66",
            status = DeviceStatus.DISABLED,
        )

        `when`(deviceMapper.selectByMacAddress("11:22:33:44:55:66")).thenReturn(disabled)

        val ex = assertThrows(BusinessException::class.java) {
            deviceService.heartbeat("11:22:33:44:55:66", DeviceHeartbeatRequest())
        }

        assertEquals(ErrorCode.DEVICE_DISABLED, ex.errorCode)
    }

    private fun anyDevice(): DeviceEntity {
        ArgumentMatchers.any(DeviceEntity::class.java)
        return DeviceEntity()
    }
}
