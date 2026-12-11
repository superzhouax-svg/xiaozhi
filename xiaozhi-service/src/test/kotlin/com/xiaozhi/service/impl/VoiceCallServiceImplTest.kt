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
import com.xiaozhi.service.ai.llm.LlmToolDefinition
import com.xiaozhi.service.ai.mcp.DefaultMcpToolExecutor
import com.xiaozhi.service.ai.memory.ConversationMemoryStore
import com.xiaozhi.service.ai.tts.StubTtsProvider
import com.xiaozhi.service.protocol.AudioParams
import com.xiaozhi.service.protocol.DeviceSessionState
import com.xiaozhi.service.protocol.McpToolCall
import com.xiaozhi.service.protocol.SessionContext
import com.xiaozhi.service.protocol.TurnMetrics
import kotlinx.coroutines.delay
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
    private val capturedAsrBytes = ByteArrayOutputStream()

    @BeforeEach
    fun setUp() {
        capturedAsrBytes.reset()
        memoryStore = ConversationMemoryStore()
        val asrProvider = object : AsrProvider {
            override suspend fun transcribe(audioBytes: ByteArray, format: String, sampleRate: Int, language: String): String =
                "今天天气怎么样"

            override suspend fun openStreamingSession(
                sampleRate: Int,
                language: String,
                onAutoSentenceEnd: ((String) -> Unit)?,
            ): StreamingAsrSession {
                // 模拟百炼 ASR 握手延迟 80ms，验证前导音频帧零丢帧防吞字
                delay(80)
                return object : StreamingAsrSession {
                    override suspend fun sendPcmChunk(pcmBytes: ByteArray) {
                        synchronized(capturedAsrBytes) { capturedAsrBytes.write(pcmBytes) }
                    }

                    override suspend fun finishAndAwaitTranscript(): String =
                        if (capturedAsrBytes.size() > 0) "流式识别结果：今天天气怎么样" else ""

                    override fun cancel() {}
                }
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
    fun `early audio frames arriving during ASR handshake are buffered with zero clipping`() = runTest {
        val ctx = SessionContext("ws-stream-1", AudioParams(format = "opus", sampleRate = 16000, frameDuration = 60))
        ctx.macAddress = "AA:BB:CC:01:02:03"

        // 1. listen(start) 同步预建有界流式 ASR Channel，随后立刻到达 2 帧前导 Opus 音频（此时上游 ASR 还在 80ms 握手中）
        ctx.transitionTo(DeviceSessionState.Listening())
        voiceCallService.beginStreamingAsr(ctx)
        val uplinkOpus = OpusStreamEncoder().encodePcmChunk(ByteArray(1920 * 2))
        assertEquals(2, uplinkOpus.size)
        uplinkOpus.forEach { assertTrue(ctx.appendUplinkAudioFrame(it)) }

        // 2. 立刻 listen(stop)，等待握手完成 + 所有前导帧解码推送完成 + 识别输出
        val turn = ctx.startNewTurn("voice_stop")
        val sink = RecordingSink()
        val metrics = voiceCallService.finishStreamingVoiceTurn(ctx, turn, emptyList(), sink)

        // 验证 2 帧 60ms Opus（2 * 1920 = 3840 字节 PCM）全部无损送达 ASR，零吞字
        assertEquals(1920 * 2, capturedAsrBytes.size())
        assertEquals(listOf("流式识别结果：今天天气怎么样"), sink.sttList)
        assertTrue("happy" in sink.emotions)
        assertEquals(listOf("今天的天气非常不错，", "阳光明媚。", "适合出去散步！"), sink.sentences)
        assertTrue(sink.audioFrames.isNotEmpty())
        assertEquals(DeviceSessionState.Idle, ctx.state.value)
        assertNotNull(sink.lastMetrics)
        assertNotNull(metrics.totalTtfaMs())

        val history = memoryStore.getRecent("AA:BB:CC:01:02:03", 10)
        assertEquals(2, history.size)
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
    fun `discovered ESP32 MCP hardware tool routes through deviceMcpInvoker after confirmation`() = runTest {
        val ctx = SessionContext("ws-hw-mcp", AudioParams(format = "opus"))
        var invokedOnDevice: String? = null
        ctx.discoveredDeviceTools = listOf(
            LlmToolDefinition(
                name = "self.audio_speaker.set_volume",
                description = "调整 ESP32 喇叭音量",
                parameters = mapOf("type" to "object"),
                hasSideEffect = true,
            ),
        )
        ctx.deviceMcpInvoker = { call ->
            invokedOnDevice = call.toolName
            "音量已调至 70%。"
        }

        val sink = RecordingSink()
        val call = McpToolCall(
            callId = "hw-1",
            toolName = "self.audio_speaker.set_volume",
            arguments = mapOf("volume" to 70),
            hasSideEffect = true,
            confirmationPrompt = "确认将音量调到 70% 吗？",
        )

        voiceCallService.handleMcpToolCall(ctx, ctx.startNewTurn("mcp_hw"), call, sink)
        assertTrue(ctx.state.value is DeviceSessionState.PendingConfirmation)

        voiceCallService.runTextToVoiceTurn(ctx, ctx.startNewTurn("confirm_hw"), "确认", sink)
        assertEquals("self.audio_speaker.set_volume", invokedOnDevice)
        assertTrue(sink.sentences.any { it.contains("音量已调至 70%") })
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
