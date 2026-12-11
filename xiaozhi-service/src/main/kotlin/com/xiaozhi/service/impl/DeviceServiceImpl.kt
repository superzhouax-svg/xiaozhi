package com.xiaozhi.service.impl

import com.xiaozhi.common.enums.DeviceStatus
import com.xiaozhi.common.exception.BusinessException
import com.xiaozhi.common.exception.ErrorCode
import com.xiaozhi.common.response.PageResponse
import com.xiaozhi.dao.entity.DeviceEntity
import com.xiaozhi.dao.mapper.AgentMapper
import com.xiaozhi.dao.mapper.DeviceMapper
import com.xiaozhi.service.DeviceService
import com.xiaozhi.service.activation.ActivationCodeStore
import com.xiaozhi.service.converter.toVO
import com.xiaozhi.service.model.dto.ActivateDeviceRequest
import com.xiaozhi.service.model.dto.CreateDeviceRequest
import com.xiaozhi.service.model.dto.DeviceHeartbeatRequest
import com.xiaozhi.service.model.dto.UpdateDeviceRequest
import com.xiaozhi.service.model.vo.DeviceVO
import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional
import java.time.Instant

@Service
class DeviceServiceImpl(
    private val deviceMapper: DeviceMapper,
    private val agentMapper: AgentMapper,
    private val activationCodeStore: ActivationCodeStore = ActivationCodeStore(),
) : DeviceService {

    @Transactional
    override fun registerDevice(request: CreateDeviceRequest): DeviceVO {
        val normalizedMac = normalizeMacAddress(request.macAddress)
        if (deviceMapper.countByMacAddress(normalizedMac) > 0) {
            throw BusinessException(ErrorCode.DEVICE_ALREADY_EXISTS, "设备 MAC 地址已注册: $normalizedMac")
        }
        request.agentId?.let { validateAgentExists(it) }

        val now = Instant.now()
        val entity = DeviceEntity(
            deviceName = request.deviceName.trim(),
            macAddress = normalizedMac,
            boardType = request.boardType.trim(),
            firmwareVersion = request.firmwareVersion.trim(),
            agentId = request.agentId,
            status = DeviceStatus.INACTIVE,
            createdAt = now,
            updatedAt = now,
        )
        deviceMapper.insert(entity)
        return entity.toVO()
    }

    @Transactional
    override fun activateDevice(request: ActivateDeviceRequest): DeviceVO {
        val ticket = activationCodeStore.consume(request.activationCode)
            ?: throw BusinessException(ErrorCode.INVALID_ACTIVATION_CODE)

        return registerDevice(
            CreateDeviceRequest(
                deviceName = request.deviceName,
                macAddress = ticket.macAddress,
                boardType = ticket.boardType,
                firmwareVersion = ticket.firmwareVersion,
                agentId = request.agentId,
            ),
        )
    }

    @Transactional(readOnly = true)
    override fun getDeviceById(id: Long): DeviceVO =
        findDeviceOrThrow(id).toVO()

    @Transactional(readOnly = true)
    override fun getDeviceByMacAddress(macAddress: String): DeviceVO {
        val normalizedMac = normalizeMacAddress(macAddress)
        val device = deviceMapper.selectByMacAddress(normalizedMac)
            ?: throw BusinessException(ErrorCode.DEVICE_NOT_FOUND, "未找到设备: $normalizedMac")
        return device.toVO()
    }

    @Transactional(readOnly = true)
    override fun listDevices(status: DeviceStatus?, page: Int, size: Int): PageResponse<DeviceVO> {
        val safePage = page.coerceAtLeast(0)
        val safeSize = size.coerceIn(1, 100)
        val total = deviceMapper.countByStatus(status)
        val items = if (total == 0L) {
            emptyList()
        } else {
            deviceMapper.selectPage(status, safePage.toLong() * safeSize, safeSize).map { it.toVO() }
        }
        return PageResponse.of(items, safePage, safeSize, total)
    }

    @Transactional
    override fun updateDevice(id: Long, request: UpdateDeviceRequest): DeviceVO {
        val device = findDeviceOrThrow(id)
        request.agentId?.let { validateAgentExists(it) }

        request.deviceName?.takeIf { it.isNotBlank() }?.let { device.deviceName = it.trim() }
        request.firmwareVersion?.takeIf { it.isNotBlank() }?.let { device.firmwareVersion = it.trim() }
        if (request.agentId != null) {
            device.agentId = request.agentId
        }
        request.status?.let { device.status = it }
        device.updatedAt = Instant.now()

        deviceMapper.update(device)
        return device.toVO()
    }

    @Transactional
    override fun heartbeat(macAddress: String, request: DeviceHeartbeatRequest): DeviceVO {
        val normalizedMac = normalizeMacAddress(macAddress)
        val device = deviceMapper.selectByMacAddress(normalizedMac)
            ?: throw BusinessException(ErrorCode.DEVICE_NOT_FOUND, "未找到设备: $normalizedMac")

        if (device.status == DeviceStatus.DISABLED) {
            throw BusinessException(ErrorCode.DEVICE_DISABLED)
        }

        val now = Instant.now()
        request.firmwareVersion?.takeIf { it.isNotBlank() }?.let { device.firmwareVersion = it.trim() }
        device.status = DeviceStatus.ONLINE
        device.lastSeenAt = now
        device.updatedAt = now

        deviceMapper.update(device)
        return device.toVO()
    }

    @Transactional
    override fun deleteDevice(id: Long) {
        val device = findDeviceOrThrow(id)
        deviceMapper.deleteById(requireNotNull(device.id))
    }

    private fun findDeviceOrThrow(id: Long): DeviceEntity =
        deviceMapper.selectById(id)
            ?: throw BusinessException(ErrorCode.DEVICE_NOT_FOUND, "未找到设备 ID: $id")

    private fun validateAgentExists(agentId: Long) {
        if (agentMapper.countById(agentId) == 0L) {
            throw BusinessException(ErrorCode.AGENT_NOT_FOUND, "关联的智能体不存在: $agentId")
        }
    }

    private fun normalizeMacAddress(macAddress: String): String =
        macAddress.trim().uppercase()
}
