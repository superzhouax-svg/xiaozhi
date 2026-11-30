package com.xiaozhi.dao.mapper

import com.xiaozhi.dao.entity.AgentEntity
import org.apache.ibatis.annotations.Mapper
import org.apache.ibatis.annotations.Param

@Mapper
interface AgentMapper {
    fun insert(entity: AgentEntity): Int
    fun update(entity: AgentEntity): Int
    fun deleteById(@Param("id") id: Long): Int
    fun selectById(@Param("id") id: Long): AgentEntity?
    fun countById(@Param("id") id: Long): Long
    fun countByName(@Param("name") name: String): Long
    fun countByEnabled(@Param("enabled") enabled: Boolean?): Long
    fun selectPage(
        @Param("enabled") enabled: Boolean?,
        @Param("offset") offset: Long,
        @Param("limit") limit: Int,
    ): List<AgentEntity>
}
