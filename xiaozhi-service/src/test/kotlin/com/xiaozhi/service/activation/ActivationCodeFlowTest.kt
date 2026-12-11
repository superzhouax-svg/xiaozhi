package com.xiaozhi.service.activation

import com.xiaozhi.common.config.XiaozhiProperties
import com.xiaozhi.common.exception.BusinessException
import com.xiaozhi.common.exception.ErrorCode
import com.xiaozhi.dao.entity.DeviceEntity
import com.xiaozhi.dao.mapper.AgentMapper
import com.xiaozhi.dao.mapper.DeviceMapper
import com.xiaozhi.service.impl.DeviceServiceImpl
import com.xiaozhi.service.impl.OtaServiceImpl
import com.xiaozhi.service.model.dto.ActivateDeviceRequest
import com.xiaozhi.service.model.dto.OtaCheckRequest
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Test
import org.mockito.ArgumentMatchers
import org.mockito.Mockito.mock
import org.mockito.Mockito.`when`

class ActivationCodeFlowTest {

    @Test
    fun `OTA issues 6-digit activation code and DeviceService activates device once`() {
        val deviceMapper = mock(DeviceMapper::class.java)
        val agentMapper = mock(AgentMapper::class.java)
        val store = ActivationCodeStore()

        val otaService = OtaServiceImpl(deviceMapper, XiaozhiProperties(), store)
        val deviceService = DeviceServiceImpl(deviceMapper, agentMapper, store)

        `when`(deviceMapper.selectByMacAddress("AA:BB:CC:99:88:77")).thenReturn(null)
        `when`(deviceMapper.countByMacAddress("AA:BB:CC:99:88:77")).thenReturn(0L)
        `when`(deviceMapper.insert(anyDevice())).thenAnswer { invocation ->
            val entity = invocation.getArgument<DeviceEntity>(0)
            entity.id = 88L
            1
        }

        val ota = otaService.checkUpdate(OtaCheckRequest(macAddress = "aa:bb:cc:99:88:77", currentVersion = "1.0.0"))
        val code = ota.activationCode
        assertNotNull(code)
        assertEquals(6, code!!.length)

        val device = deviceService.activateDevice(ActivateDeviceRequest(activationCode = code, deviceName = "客厅小智"))
        assertEquals(88L, device.id)
        assertEquals("AA:BB:CC:99:88:77", device.macAddress)

        // 激活码消费后不可重复使用
        val ex = assertThrows(BusinessException::class.java) {
            deviceService.activateDevice(ActivateDeviceRequest(activationCode = code, deviceName = "重复认领"))
        }
        assertEquals(ErrorCode.INVALID_ACTIVATION_CODE, ex.errorCode)
    }

    private fun anyDevice(): DeviceEntity {
        ArgumentMatchers.any(DeviceEntity::class.java)
        return DeviceEntity()
    }
}
