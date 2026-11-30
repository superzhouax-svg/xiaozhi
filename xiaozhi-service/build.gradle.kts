plugins {
    `java-library`
}

dependencies {
    api(project(":xiaozhi-common"))
    // 使用 implementation 封装数据访问层，确保表现层 (xiaozhi-web) 无法跨层直接引用 Entity / Mapper
    implementation(project(":xiaozhi-dao"))

    // Kotlin Coroutines 全链路非阻塞并发
    api("org.jetbrains.kotlinx:kotlinx-coroutines-core")
    api("org.jetbrains.kotlinx:kotlinx-coroutines-reactor")

    // 纯 JVM Opus <-> PCM 编解码（零 JNI 依赖，macOS/Windows/Linux 跨平台）
    implementation("io.github.jaredmdobson:concentus:1.0.2")

    api("org.springframework.boot:spring-boot-starter-webflux")
    api("org.springframework.boot:spring-boot-starter-validation")

    testImplementation("org.jetbrains.kotlinx:kotlinx-coroutines-test")
}
