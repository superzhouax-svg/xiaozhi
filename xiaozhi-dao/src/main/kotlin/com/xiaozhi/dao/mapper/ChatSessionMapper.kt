package com.xiaozhi.dao.mapper

import com.xiaozhi.dao.entity.ChatSessionEntity
import org.apache.ibatis.annotations.Mapper
import org.apache.ibatis.annotations.Param

@Mapper
interface ChatSessionMapper {
    fun insert(entity: ChatSessionEntity): Int
    fun deleteById(@Param("id") id: Long): Int
    fun selectBySessionKey(@Param("sessionKey") sessionKey: String): ChatSessionEntity?
    fun countByDeviceId(@Param("deviceId") deviceId: Long): Long
    fun selectPageByDeviceId(
        @Param("deviceId") deviceId: Long,
        @Param("offset") offset: Long,
        @Param("limit") limit: Int,
    ): List<ChatSessionEntity>
}
