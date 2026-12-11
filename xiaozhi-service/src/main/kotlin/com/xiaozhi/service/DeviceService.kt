package com.xiaozhi.service

import com.xiaozhi.common.enums.DeviceStatus
import com.xiaozhi.common.response.PageResponse
import com.xiaozhi.service.model.dto.ActivateDeviceRequest
import com.xiaozhi.service.model.dto.CreateDeviceRequest
import com.xiaozhi.service.model.dto.DeviceHeartbeatRequest
import com.xiaozhi.service.model.dto.UpdateDeviceRequest
import com.xiaozhi.service.model.vo.DeviceVO

interface DeviceService {
    fun registerDevice(request: CreateDeviceRequest): DeviceVO
    fun activateDevice(request: ActivateDeviceRequest): DeviceVO
    fun getDeviceById(id: Long): DeviceVO
    fun getDeviceByMacAddress(macAddress: String): DeviceVO
    fun listDevices(status: DeviceStatus?, page: Int, size: Int): PageResponse<DeviceVO>
    fun updateDevice(id: Long, request: UpdateDeviceRequest): DeviceVO
    fun heartbeat(macAddress: String, request: DeviceHeartbeatRequest): DeviceVO
    fun deleteDevice(id: Long)
}
