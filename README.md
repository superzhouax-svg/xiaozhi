# Xiaozhi Backend (小智后端)

基于 **Kotlin 2.1 + Coroutines + Gradle 多模块 (Kotlin DSL) + Spring Boot 3.4 + MyBatis 3 + MySQL 8** 构建的**物理隔离三层架构**后端服务，完整对齐 **`xiaozhi-esp32`** 端云协议，内置 **阿里云百炼（DashScope）全栈流式语音通话管线**、**Concentus 纯 JVM Opus 60ms 匀速发包**、**双向 MCP JSON-RPC 2.0 控硬件**以及 **浏览器模拟器与管理台**。

## 多模块三层架构（编译期强制单向依赖）

```text
xiaozhi-web     (表现层 + Spring Boot 启动器 + 鉴权/限流 + simulator.html / admin.html)
     │  implementation（编译期看不到 Entity / Mapper）
     ▼
xiaozhi-service (业务逻辑层 + 三协程有界 Channel 语音管线 + Concentus + 百炼全栈)
     │  implementation（封装持久化细节，不向上暴露 Entity）
     ▼
xiaozhi-dao     (数据访问层：MyBatis Entity + Mapper + XML + MySQL 8 DDL)
     │  api
     ▼
xiaozhi-common  (公共基础层：响应封装 / 错误码 / 枚举 / 全局配置属性)
```

## 核心特性

- **端云协议严格对齐**：兼容 `xiaozhi-esp32` 官方 `POST /ota` 与 `/ws/xiaozhi`（`Device-Id` 请求头、60ms 裸 Opus 帧、`hello / listen / stt / llm / tts / abort / mcp`）。
- **低延迟全非阻塞协程流水线**：
  - `listen(start)` 瞬间同步预建有界音频缓冲 Channel（彻底防前 200ms 丢字）+ 实时流式 Paraformer ASR + 60 秒单次收音超时看门狗；
  - `qwen-flash` SSE 流式吐字 + 情绪标签剥离联动屏幕表情 + 首句 6 字弱标点激进切句；
  - 单轮复用 1 条 CosyVoice 双向流 + 纯 JVM `Concentus` 60ms 编码 + `System.nanoTime()` 漂移校准匀速发包；
  - `abort` / 新唤醒 100ms 级 `turnJob.cancel()` 打断清理；每轮输出 `t0 ~ t3` 耗时埋点。
- **双向 MCP 工具闭环**：支持握手自动 `tools/list` 发现 ESP32 硬件工具并透传 `tools/call`，内置时间/计算工具；无副作用自动注入防冷场垫话，有副作用强制经过 `PENDING_CONFIRMATION` 二次确认与幂等校验。
- **多轮记忆与持久化**：未连 MySQL 时自动使用设备级滑动窗口内存记忆；连上 MySQL 后按 `macAddress` 自动续接/创建默认会话持久化。
- **公网安全与限流**：支持可选 `XIAOZHI_ADMIN_API_KEY` 管理鉴权、`XIAOZHI_WS_TOKEN_SECRET` 设备 HMAC Token 签发校验，以及按设备并发与每分钟轮次限流。

## 快速启动

### 方式一：本地直接启动（无需 MySQL 即可先体验模拟语音通话）

```bash
# 带上阿里云百炼 Key 启动（不传 Key 也能跑本地 Stub 联调模式）
DASHSCOPE_API_KEY=sk-你的百炼Key ./gradlew :xiaozhi-web:bootRun
```

启动后访问：
- **ESP32-S3 语音通话模拟器**：`http://localhost:8080/simulator.html`
- **设备与智能体管理台**：`http://localhost:8080/admin.html`

### 方式二：Docker Compose 一键部署（自动拉起 MySQL 8 + 初始化建表 + 后端服务）

```bash
DASHSCOPE_API_KEY=sk-你的百炼Key \
DB_PASSWORD=your_mysql_password \
XIAOZHI_ADMIN_API_KEY=your_admin_secret \
XIAOZHI_WS_TOKEN_SECRET=your_ws_hmac_secret \
docker compose up -d --build
```

## 编译与测试

```bash
./gradlew clean build
```
