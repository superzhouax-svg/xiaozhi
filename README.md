# Xiaozhi Backend (小智后端)

基于 **Kotlin + Gradle 多模块 (Kotlin DSL) + Spring Boot 3.4 + MyBatis 3 + MySQL 8** 构建的**物理隔离三层架构**后端框架，内置 **阿里云百炼（DashScope）全栈实时语音通话管线**（Paraformer ASR + 通义千问 SSE + CosyVoice TTS）以及 **ESP32-S3 浏览器语音通话模拟器**。

## 多模块三层架构（编译期强制单向依赖）

```text
xiaozhi-web (表现层 + Spring Boot 启动器 + ESP32 Web 模拟器)
     │  implementation（编译期看不到 Entity / Mapper）
     ▼
xiaozhi-service (业务逻辑层 + 阿里云百炼流式语音管线)
     │  implementation（封装持久化细节，不向上暴露 Entity）
     ▼
xiaozhi-dao (数据访问层：MyBatis Entity + Mapper + XML + MySQL DDL)
     │  api
     ▼
xiaozhi-common (公共基础层：响应封装 / 错误码 / 枚举 / 配置属性)
```

## 阿里云百炼（DashScope）全栈语音链路

只需配置 **一个 `DASHSCOPE_API_KEY`**，即可同时驱动整条 ESP32 实时语音通话管线：

| 环节 | 百炼模型（可在 yml 覆盖） | 实现类 |
| --- | --- | --- |
| **ASR 语音识别** | `paraformer-realtime-v2`（WebSocket） | `DashScopeParaformerAsrProvider` |
| **LLM 流式对话** | `qwen-turbo`（OpenAI 兼容 SSE） | `OpenAiSseLlmProvider` |
| **实时断句** | 标点切分，降低首字延迟（TTFA） | `SentenceStreamSplitter` |
| **TTS 语音合成** | `cosyvoice-v2` / `longxiaochun_v2`（WebSocket 流式） | `DashScopeCosyVoiceTtsProvider` |

> 未配置 `DASHSCOPE_API_KEY` 时，三个环节都会自动降级为本地 Stub 联调模式，不报错、零成本测试协议闭环。

## 无 ESP32 硬件时的模拟环境测试（开箱即用）

后端内置了 **ESP32-S3 浏览器语音通话模拟器**（`xiaozhi-web/src/main/resources/static/simulator.html`），使用与真实 ESP32 完全一致的 `/ws/xiaozhi` WebSocket 协议（16kHz 16-bit Mono PCM 音频帧 + JSON 信令）。

1. **启动后端**（本地 dev 模式即使尚未配置 MySQL 也可先启动模拟器测试语音通话）：
```bash
DASHSCOPE_API_KEY=sk-你的百炼Key ./gradlew :xiaozhi-web:bootRun
```
2. **浏览器打开模拟器**：
   访问 `http://localhost:8080/simulator.html`
3. **测试步骤**：
   - 点击 **「连接设备」**（自动发送 ESP32 `hello` 握手并显示 `AI 模式：阿里云百炼实时语音`）
   - 点击 **「开始说话」** 对着电脑麦克风说话，再点击 **「结束说话」** → 实时看到识别字幕、通义千问 SSE 流式回复，并直接听见 CosyVoice 流式语音播报
   - 播报过程中可随时点 **「打断播报（Abort）」** 测试语音通话打断

## 接入 MySQL 数据库

准备好 MySQL 8 后，先执行建库建表脚本：
```bash
mysql -u root -p < xiaozhi-dao/src/main/resources/db/schema.sql
```
启动时传入数据库连接信息即可启用完整的设备/智能体/历史会话持久化：
```bash
DB_URL="jdbc:mysql://127.0.0.1:3306/xiaozhi?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=Asia/Shanghai&characterEncoding=utf8" \
DB_USERNAME=root \
DB_PASSWORD=your_password \
DASHSCOPE_API_KEY=sk-你的百炼Key \
./gradlew :xiaozhi-web:bootRun
```

## 编译与测试

```bash
./gradlew build
```
