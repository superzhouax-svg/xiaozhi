package com.xiaozhi.web

import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.context.properties.ConfigurationPropertiesScan
import org.springframework.boot.runApplication

/**
 * 小智后端 Spring Boot 启动器（位于表现层 xiaozhi-web）
 */
@SpringBootApplication(scanBasePackages = ["com.xiaozhi"])
@ConfigurationPropertiesScan(basePackages = ["com.xiaozhi.common.config"])
class XiaozhiApplication

fun main(args: Array<String>) {
    runApplication<XiaozhiApplication>(*args)
}
