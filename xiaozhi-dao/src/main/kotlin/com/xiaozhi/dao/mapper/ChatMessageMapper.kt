package com.xiaozhi.dao.mapper

import com.xiaozhi.dao.entity.ChatMessageEntity
import org.apache.ibatis.annotations.Mapper
import org.apache.ibatis.annotations.Param

@Mapper
interface ChatMessageMapper {
    fun insert(entity: ChatMessageEntity): Int
    fun selectBySessionIdAsc(@Param("sessionId") sessionId: Long): List<ChatMessageEntity>
    fun selectRecentBySessionIdDesc(
        @Param("sessionId") sessionId: Long,
        @Param("limit") limit: Int,
    ): List<ChatMessageEntity>
    fun deleteBySessionId(@Param("sessionId") sessionId: Long): Int
}
