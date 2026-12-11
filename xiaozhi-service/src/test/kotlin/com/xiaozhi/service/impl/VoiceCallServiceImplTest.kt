package com.xiaozhi.service.impl

import com.xiaozhi.common.config.XiaozhiProperties
import com.xiaozhi.dao.mapper.AgentMapper
import com.xiaozhi.dao.mapper.ChatMessageMapper
import com.xiaozhi.dao.mapper.ChatSessionMapper
import com.xiaozhi.dao.mapper.DeviceMapper
import com.xiaozhi.service.VoiceCallSink
import com.xiaozhi.service.ai.asr.AsrProvider
import com.xiaozhi.service.ai.asr.StreamingAsrSession
import com.xiaozhi.service.ai.audio.OpusStreamEncoder
import com.xiaozhi.service.ai.llm.LlmChatRequest
import com.xiaozhi.service.ai.llm.LlmProvider
import com.xiaozhi.service.ai.llm.LlmStreamEvent
import com.xiaozhi.service.ai.mcp.DefaultMcpToolExecutor
import com.xiaozhi.service.ai.memory.ConversationMemoryStore
import com.xiaozhi.service.ai.tts.StubTtsProvider
import com.xiaozhi.service.protocol.AudioParams
import com.xiaozhi.service.protocol.DeviceSessionState
import com.xiaozhi.service.protocol.McpToolCall
import com.xiaozhi.service.protocol.SessionContext
import com.xiaozhi.service.protocol.TurnMetrics
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flowOf
import kotlinx.coroutines.test.runTest
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.mockito.Mockito.mock
import reactor.core.publisher.Flux
import java.io.ByteArrayOutputStream

class VoiceCallServiceImplTest {

    private lateinit var memoryStore: ConversationMemoryStore
    private lateinit var voiceCallService: VoiceCallServiceImpl

    @BeforeEach
    fun setUp() {
        memoryStore = ConversationMemoryStore()
        val asrProvider = object : AsrProvider {
            override suspend fun transcribe(audioBytes: ByteArray, format: String, sampleRate: Int, language: String): String =
                "今天天气怎么样"

            override suspend fun openStreamingSession(
                sampleRate: Int,
                language: String,
                onAutoSentenceEnd: ((String) -> Unit)?,
            ): StreamingAsrSession = object : StreamingAsrSession {
                private val received = ByteArrayOutputStream()
                override suspend fun sendPcmChunk(pcmBytes: ByteArray) { received.write(pcmBytes) }
                override suspend fun finishAndAwaitTranscript(): String =
                    if (received.size() > 0) "流式识别结果：今天天气怎么样" else ""
                override fun cancel() {}
            }
        }
        val llmProvider = object : LlmProvider {
            override fun streamChat(request: LlmChatRequest): Flux<String> =
                Flux.just("[happy]今天的天气非常不错，", "阳光明媚。", "适合出去散步！")

            override fun streamChatFlow(request: LlmChatRequest): Flow<String> =
                flowOf("[happy]今天的天气非常不错，", "阳光明媚。", "适合出去散步！")

            override fun streamChatEvents(request: LlmChatRequest): Flow<LlmStreamEvent> {
                if (request.userInput.contains("几点")) {
                    return flowOf(
                        LlmStreamEvent.ToolCallRequested(
                            McpToolCall(callId = "t1", toolName = "get_current_time", hasSideEffect = false),
                        ),
                    )
                }
                return flowOf(
                    LlmStreamEvent.TextDelta("[happy]今天的天气非常不错，"),
                    LlmStreamEvent.TextDelta("阳光明媚。"),
                    LlmStreamEvent.TextDelta("适合出去散步！"),
                )
            }
        }
        voiceCallService = VoiceCallServiceImpl(
            deviceMapper = mock(DeviceMapper::class.java),
            agentMapper = mock(AgentMapper::class.java),
            sessionMapper = mock(ChatSessionMapper::class.java),
            messageMapper = mock(ChatMessageMapper::class.java),
            asrProvider = asrProvider,
            llmProvider = llmProvider,
            ttsProvider = StubTtsProvider(),
            mcpToolExecutor = DefaultMcpToolExecutor(),
            memoryStore = memoryStore,
            properties = XiaozhiProperties(),
        )
    }

    @Test
    fun `streaming ASR + emotion stripping + aggressive split + duplex TTS + multi-turn memory + t0-t3 metrics`() = runTest {
        val ctx = SessionContext("ws-stream-1", AudioParams(format = "opus", sampleRate = 16000, frameDuration = 60))
        ctx.macAddress = "AA:BB:CC:01:02:03"

        // 1. 模拟 listen(start) 实时开启流式 ASR 并推送 Opus 帧
        ctx.transitionTo(DeviceSessionState.Listening())
        voiceCallService.startStreamingAsr(ctx)
        val uplinkOpus = OpusStreamEncoder().encodePcmChunk(ByteArray(1920 * 2))
        uplinkOpus.forEach { ctx.currentStreamingAsr()?.enqueueFrame(it) }

        // 2. listen(stop) 完成流式 ASR 并运行三协程语音回复
        val turn = ctx.startNewTurn("voice_stop")
        val sink = RecordingSink()
        val metrics = voiceCallService.finishStreamingVoiceTurn(ctx, turn, emptyList(), sink)

        assertEquals(listOf("流式识别结果：今天天气怎么样"), sink.sttList)
        assertTrue("happy" in sink.emotions)
        // [happy] 标签已被剥离，不送入 TTS，且首句满 6 字遇逗号立即切出
        assertEquals(listOf("今天的天气非常不错，", "阳光明媚。", "适合出去散步！"), sink.sentences)
        assertTrue(sink.audioFrames.isNotEmpty())
        assertEquals(DeviceSessionState.Idle, ctx.state.value)
        assertNotNull(sink.lastMetrics)
        assertNotNull(metrics.totalTtfaMs())

        // 验证多轮内存记忆已自动落入滑动窗口
        val history = memoryStore.getRecent("AA:BB:CC:01:02:03", 10)
        assertEquals(2, history.size)
        assertEquals("流式识别结果：今天天气怎么样", history[0].content)

        ctx.close()
    }

    @Test
    fun `LLM tool_calls automatically trigger filler phrase and built-in MCP tool execution`() = runTest {
        val ctx = SessionContext("ws-tool-1", AudioParams(format = "opus"))
        val sink = RecordingSink()

        voiceCallService.runTextToVoiceTurn(ctx, ctx.startNewTurn("ask_time"), "现在几点了", sink)
        assertTrue(sink.sentences.any { it.contains("正在查询") })
        assertTrue(sink.sentences.any { it.contains("北京时间") })
        assertEquals(DeviceSessionState.Idle, ctx.state.value)

        ctx.close()
    }

    @Test
    fun `side-effect MCP tool enters PendingConfirmation and executes idempotently after confirmation`() = runTest {
        val ctx = SessionContext("ws-confirm-1", AudioParams(format = "opus"))
        val sink = RecordingSink()

        val writeCall = McpToolCall(
            callId = "w1",
            toolName = "device_control",
            arguments = mapOf("action" to "关闭客厅灯"),
            hasSideEffect = true,
            confirmationPrompt = "确认要关闭客厅灯吗？",
        )
        voiceCallService.handleMcpToolCall(ctx, ctx.startNewTurn("mcp_write"), writeCall, sink)
        assertTrue(ctx.state.value is DeviceSessionState.PendingConfirmation)

        voiceCallService.runTextToVoiceTurn(ctx, ctx.startNewTurn("confirm"), "确认", sink)
        assertTrue(sink.sentences.any { it.contains("关闭客厅灯") })
        assertEquals(DeviceSessionState.Idle, ctx.state.value)

        ctx.close()
    }

    private class RecordingSink : VoiceCallSink {
        val sttList = mutableListOf<String>()
        val emotions = mutableListOf<String>()
        val sentences = mutableListOf<String>()
        val audioFrames = mutableListOf<ByteArray>()
        var lastMetrics: TurnMetrics? = null

        override suspend fun onStt(text: String) { sttList.add(text) }
        override suspend fun onLlmDelta(delta: String, emotion: String?) { emotion?.let { emotions.add(it) } }
        override suspend fun onTtsStart(voice: String, format: String, sampleRate: Int) {}
        override suspend fun onTtsSentenceStart(sentence: String) { sentences.add(sentence) }
        override suspend fun onAudioFrame(frame: ByteArray) { audioFrames.add(frame) }
        override suspend fun onTtsStop(fullText: String, reason: String?) {}
        override suspend fun onMetrics(metrics: TurnMetrics) { lastMetrics = metrics }
        override suspend fun onError(message: String) {}
    }
}
