package com.xiaozhi.dao.mapper

import com.xiaozhi.common.enums.DeviceStatus
import com.xiaozhi.dao.entity.DeviceEntity
import org.apache.ibatis.annotations.Mapper
import org.apache.ibatis.annotations.Param

@Mapper
interface DeviceMapper {
    fun insert(entity: DeviceEntity): Int
    fun update(entity: DeviceEntity): Int
    fun deleteById(@Param("id") id: Long): Int
    fun selectById(@Param("id") id: Long): DeviceEntity?
    fun selectByMacAddress(@Param("macAddress") macAddress: String): DeviceEntity?
    fun countByMacAddress(@Param("macAddress") macAddress: String): Long
    fun countByStatus(@Param("status") status: DeviceStatus?): Long
    fun selectPage(
        @Param("status") status: DeviceStatus?,
        @Param("offset") offset: Long,
        @Param("limit") limit: Int,
    ): List<DeviceEntity>
}
