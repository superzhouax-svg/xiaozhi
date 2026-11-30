# Xiaozhi Backend 工程规范与架构约束 (CLAUDE.md)

本项目为 **小智 AI (`xiaozhi-esp32`)** 后端服务，采用 **Kotlin 2.1 + Gradle 多模块三层架构 + Spring Boot 3.4 + MyBatis 3 + MySQL 8 + 阿里云百炼（DashScope）**。

所有新增代码与重构必须严格遵守以下架构与工程红线：

---

## 0. 模块分层约束（编译期强制单向依赖）

严格遵循 `xiaozhi-web -> xiaozhi-service -> xiaozhi-dao -> xiaozhi-common` 单向依赖：

- `xiaozhi-common`：公共基础层（`ApiResponse`、`PageResponse`、`ErrorCode`、`BusinessException`、枚举、`XiaozhiProperties`），零业务依赖。
- `xiaozhi-dao`：数据访问层（MyBatis `Entity`、`Mapper` 接口、`resources/mapper/*.xml`、`db/schema.sql`），只依赖 `common`。
- `xiaozhi-service`：业务逻辑层与 AI 语音流式管线（`ai/llm`、`ai/asr`、`ai/tts`、`ai/pipeline`、`model/dto`、`model/vo`、`converter`），通过 `implementation` 封装 `xiaozhi-dao`，禁止向 `web` 暴露 `Entity` 或 `Mapper`。
- `xiaozhi-web`：表现层与 Spring Boot 启动器（REST/SSE `controller`、`websocket`、全局异常处理、模拟器静态页），严禁跨层引用 `xiaozhi-dao`。

---

## 1. 技术栈与跨平台约束

- **全链路非阻塞异步**：统一基于 **Kotlin Coroutines**（搭配 Spring WebFlux `WebClient` / 非阻塞 WebSocket）实现；严禁在业务与音频链路中出现 `Thread.sleep()`、阻塞式 I/O 或 `runBlocking`。
- **纯 JVM 音频编解码**：强制使用纯 Java 实现的 **`Concentus`** 处理 PCM（16kHz、单声道、16-bit）与 Opus 帧互转；严禁引入依赖本地 `.so/.dll` 的 JNI/C 库，确保单 Jar 包在 macOS、Windows 和 Linux 上零配置跨平台运行。
- **协议严格对齐**：兼容 `xiaozhi-esp32` 端云协议——WebSocket **Text 帧**仅传输 JSON 信令（`hello`、`listen`、`stt`、`llm`、`tts`、`abort`、`mcp`），**Binary 帧**仅传输裸 Opus 音频数据包（不加额外自定义包头）。

---

## 2. 并发模型与打断（Barge-in）约束

- **显式状态机建模**：单路设备的生命周期状态（`IDLE`、`LISTENING`、`THINKING`、`SPEAKING`、`PENDING_CONFIRMATION`、`ABORTED`）必须使用 `sealed interface` / `enum` 显式管理，禁止使用多个散落的 `Boolean` 标志位控制状态流转。
- **对话轮次（Turn）协程树隔离**：每个 WebSocket 连接维护独立的 `SessionContext`；每一轮 AI 回复必须绑定独立的子作用域（`turnJob = SupervisorJob()`），下挂 `LLM 流式拉取`、`TTS 合成` 和 `Opus 发包` 三个协程，通过有界 `Channel` 串联。
- **100ms 级打断清理**：收到端侧 `abort` 信令或新一轮 `listen(start)` 时，主控协程必须立即调用 `turnJob.cancel()`，瞬间关闭上游 LLM/TTS 流式连接并清空本地音频缓冲队列，确保无旧音频残留、无协程泄漏。
- **60ms 匀速发包限速**：严禁将 TTS 合成的音频一次性全量下发（ESP32 端侧缓冲区极小，会直接溢出丢包且无法打断）；下行发包协程必须严格按 **60ms/帧** 的节奏（结合 `System.nanoTime()` 校准时间漂移）匀速推送 Binary 帧。

---

## 3. 低延迟流水线约束

- **流式并行不等待**：`Opus解码 → ASR → 文本切句 → LLM → TTS → Opus编码 → 定时发包` 必须全链路流式执行，禁止等待上一步完全结束再启动下一步。
- **首句激进切分策略**：LLM 流式吐字时，**第一句话**只要累计满 6~10 个字符且遇到逗号/顿号等弱停顿标点，立即切出送入 TTS 抢出首声；从第二句起恢复按句号/感叹号/问号切分，兼顾首字延迟（目标 `< 1000ms`）与播报自然度。
- **长连接池复用**：ASR、LLM、TTS 客户端必须复用全局单例 HTTP/WebSocket 连接池，禁止按对话轮次重复创建连接。

---

## 4. MCP 工具调用与可靠性约束

- **语音防冷场（Filler 垫话）**：当 LLM 触发 `tool_calls` 调用 MCP 工具或外部业务接口时，在异步挂起等待结果的同时，必须先向 TTS 通道注入一句短提示语（如“正在查询，请稍等”），避免硬件端长时间静默。
- **状态变更二次确认**：涉及设备控制、数据写入或外部通知等有副作用的 MCP 工具，必须在状态机中经过二次确认节点（`PENDING_CONFIRMATION`）并做幂等校验，禁止单轮模糊语音直接触发执行。

---

## 5. 可观测性与日志约束

- **端到端耗时埋点**：单轮对话上下文必须记录并输出四个关键时间戳：
  - `t0`：端侧收音结束（`listen(stop)`）
  - `t1`：ASR 最终文本返回
  - `t2`：LLM 首 Token 到达
  - `t3`：首帧 Opus 音频下发
  输出各阶段耗时（`ASR = t1 - t0`、`LLM TTFT = t2 - t1`、`TTS+Encode = t3 - t2`、`TTFA 总首音延迟 = t3 - t0`），用于量化验证延迟优化效果。
