plugins {
    id("org.springframework.boot")
}

dependencies {
    // 表现层只依赖业务逻辑层，严禁跨层依赖数据访问层 (xiaozhi-dao)
    implementation(project(":xiaozhi-service"))

    implementation("org.springframework.boot:spring-boot-starter-web")
    implementation("org.springframework.boot:spring-boot-starter-websocket")
    implementation("org.springframework.boot:spring-boot-starter-actuator")

    // MySQL 8 数据库驱动
    runtimeOnly("com.mysql:mysql-connector-j")
}
