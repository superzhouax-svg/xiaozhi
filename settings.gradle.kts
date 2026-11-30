pluginManagement {
    repositories {
        maven { url = uri("https://maven.aliyun.com/repository/gradle-plugin") }
        maven { url = uri("https://maven.aliyun.com/repository/public") }
        gradlePluginPortal()
        mavenCentral()
    }
}

rootProject.name = "xiaozhi-backend"

// 经典三层架构物理多模块划分（严格单向依赖：web -> service -> dao -> common）
include(
    "xiaozhi-common",
    "xiaozhi-dao",
    "xiaozhi-service",
    "xiaozhi-web",
)
