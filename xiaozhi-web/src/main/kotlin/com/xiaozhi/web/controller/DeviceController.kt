package com.xiaozhi.web.controller

import com.xiaozhi.common.enums.DeviceStatus
import com.xiaozhi.common.response.ApiResponse
import com.xiaozhi.common.response.PageResponse
import com.xiaozhi.service.DeviceService
import com.xiaozhi.service.model.dto.ActivateDeviceRequest
import com.xiaozhi.service.model.dto.CreateDeviceRequest
import com.xiaozhi.service.model.dto.DeviceHeartbeatRequest
import com.xiaozhi.service.model.dto.UpdateDeviceRequest
import com.xiaozhi.service.model.vo.DeviceVO
import jakarta.validation.Valid
import org.springframework.http.HttpStatus
import org.springframework.web.bind.annotation.DeleteMapping
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.PatchMapping
import org.springframework.web.bind.annotation.PathVariable
import org.springframework.web.bind.annotation.PostMapping
import org.springframework.web.bind.annotation.RequestBody
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.RequestParam
import org.springframework.web.bind.annotation.ResponseStatus
import org.springframework.web.bind.annotation.RestController

@RestController
@RequestMapping("/api/v1/devices")
class DeviceController(
    private val deviceService: DeviceService,
) {

    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    fun registerDevice(@Valid @RequestBody request: CreateDeviceRequest): ApiResponse<DeviceVO> =
        ApiResponse.ok(deviceService.registerDevice(request), "设备注册成功")

    /**
     * 通过 OTA 下发的 6 位激活码一键认领并绑定 ESP32 设备
     */
    @PostMapping("/activate")
    @ResponseStatus(HttpStatus.CREATED)
    fun activateDevice(@Valid @RequestBody request: ActivateDeviceRequest): ApiResponse<DeviceVO> =
        ApiResponse.ok(deviceService.activateDevice(request), "设备激活绑定成功")

    @GetMapping("/{id}")
    fun getDevice(@PathVariable id: Long): ApiResponse<DeviceVO> =
        ApiResponse.ok(deviceService.getDeviceById(id))

    @GetMapping("/mac/{macAddress}")
    fun getDeviceByMac(@PathVariable macAddress: String): ApiResponse<DeviceVO> =
        ApiResponse.ok(deviceService.getDeviceByMacAddress(macAddress))

    @GetMapping
    fun listDevices(
        @RequestParam(required = false) status: DeviceStatus?,
        @RequestParam(defaultValue = "0") page: Int,
        @RequestParam(defaultValue = "20") size: Int,
    ): ApiResponse<PageResponse<DeviceVO>> =
        ApiResponse.ok(deviceService.listDevices(status, page, size))

    @PatchMapping("/{id}")
    fun updateDevice(
        @PathVariable id: Long,
        @Valid @RequestBody request: UpdateDeviceRequest,
    ): ApiResponse<DeviceVO> =
        ApiResponse.ok(deviceService.updateDevice(id, request), "设备更新成功")

    @PostMapping("/mac/{macAddress}/heartbeat")
    fun heartbeat(
        @PathVariable macAddress: String,
        @Valid @RequestBody(required = false) request: DeviceHeartbeatRequest?,
    ): ApiResponse<DeviceVO> =
        ApiResponse.ok(deviceService.heartbeat(macAddress, request ?: DeviceHeartbeatRequest()))

    @DeleteMapping("/{id}")
    fun deleteDevice(@PathVariable id: Long): ApiResponse<Unit> {
        deviceService.deleteDevice(id)
        return ApiResponse.ok(message = "设备已删除")
    }
}
