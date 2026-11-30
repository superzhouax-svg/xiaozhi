package com.xiaozhi.dao.config

import org.mybatis.spring.annotation.MapperScan
import org.springframework.context.annotation.Configuration

/**
 * 数据访问层配置：集中扫描 MyBatis Mapper 接口，封装数据库持久化细节
 */
@Configuration
@MapperScan("com.xiaozhi.dao.mapper")
class MyBatisDaoConfig
