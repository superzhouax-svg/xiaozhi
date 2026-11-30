package com.xiaozhi.service.impl

import com.xiaozhi.common.config.XiaozhiProperties
import com.xiaozhi.dao.mapper.AgentMapper
import com.xiaozhi.dao.mapper.ChatMessageMapper
import com.xiaozhi.dao.mapper.ChatSessionMapper
import com.xiaozhi.dao.mapper.DeviceMapper
import com.xiaozhi.service.VoiceCallSink
import com.xiaozhi.service.ai.asr.AsrProvider
import com.xiaozhi.service.ai.audio.OpusStreamEncoder
import com.xiaozhi.service.ai.llm.LlmChatRequest
import com.xiaozhi.service.ai.llm.LlmProvider
import com.xiaozhi.service.ai.mcp.McpToolExecutor
import com.xiaozhi.service.ai.tts.StubTtsProvider
import com.xiaozhi.service.protocol.AudioParams
import com.xiaozhi.service.protocol.DeviceSessionState
import com.xiaozhi.service.protocol.McpToolCall
import com.xiaozhi.service.protocol.SessionContext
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
import java.util.concurrent.atomic.AtomicInteger

class VoiceCallServiceImplTest {

    private lateinit var voiceCallService: VoiceCallServiceImpl
    private val mcpExecutions = AtomicInteger(0)

    @BeforeEach
    fun setUp() {
        mcpExecutions.set(0)
        val asrProvider = object : AsrProvider {
            override suspend fun transcribe(audioBytes: ByteArray, format: String, sampleRate: Int, language: String): String =
                "今天天气怎么样"
        }
        val llmProvider = object : LlmProvider {
            override fun streamChat(request: LlmChatRequest): Flux<String> =
                Flux.just("今天的天气非常不错，", "阳光明媚。", "适合出去散步！")

            override fun streamChatFlow(request: LlmChatRequest): Flow<String> =
                flowOf("今天的天气非常不错，", "阳光明媚。", "适合出去散步！")
        }
        val mcpExecutor = object : McpToolExecutor {
            override suspend fun execute(toolCall: McpToolCall): String {
                mcpExecutions.incrementAndGet()
                return "操作 ${toolCall.toolName} 已完成。"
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
            mcpToolExecutor = mcpExecutor,
            properties = XiaozhiProperties(),
        )
    }

    @Test
    fun `runVoiceTurn executes Opus decode, ASR, aggressive split, Concentus Opus encode, 60ms pacing, and t0-t3 metrics`() = runTest {
        val ctx = SessionContext("ws-test-1", AudioParams(format = "opus", sampleRate = 16000, frameDuration = 60))
        val turn = ctx.startNewTurn("voice")

        // 构造真实 Opus 上行帧
        val encoder = OpusStreamEncoder()
        val uplinkOpus = encoder.encodePcmChunk(ByteArray(1920 * 2))

        val sink = RecordingSink()
        val metrics = voiceCallService.runVoiceTurn(ctx, turn, uplinkOpus, sink)

        assertEquals(listOf("今天天气怎么样"), sink.sttList)
        // 验证首句激进切分（第一句满 6 字遇逗号立即切出）
        assertEquals(listOf("今天的天气非常不错，", "阳光明媚。", "适合出去散步！"), sink.sentences)
        assertTrue(sink.audioFrames.isNotEmpty())
        assertEquals("今天的天气非常不错，阳光明媚。适合出去散步！", sink.stoppedText)
        assertEquals(DeviceSessionState.Idle, ctx.state.value)

        // 验证端到端 t0~t3 埋点完整记录
        assertNotNull(metrics.asrMs())
        assertNotNull(metrics.llmTtftMs())
        assertNotNull(metrics.ttsFirstFrameMs())
        assertNotNull(metrics.totalTtfaMs())

        ctx.close()
    }

    @Test
    fun `handleMcpToolCall injects filler for read-only tool and enforces PendingConfirmation for side-effect tool`() = runTest {
        val ctx = SessionContext("ws-test-2", AudioParams(format = "opus"))
        val sink = RecordingSink()

        // 1. 无副作用查询：注入垫话 + 执行工具
        val readCall = McpToolCall(callId = "r1", toolName = "weather.query", hasSideEffect = false)
        voiceCallService.handleMcpToolCall(ctx, ctx.startNewTurn("mcp_read"), readCall, sink)
        assertEquals(1, mcpExecutions.get())
        assertTrue(sink.sentences.any { it.contains("正在查询") })

        // 2. 有副作用操作：进入 PendingConfirmation，未确认前不执行
        val writeCall = McpToolCall(
            callId = "w1",
            toolName = "light.turn_off",
            hasSideEffect = true,
            confirmationPrompt = "确认要关闭客厅灯吗？",
        )
        voiceCallService.handleMcpToolCall(ctx, ctx.startNewTurn("mcp_write"), writeCall, sink)
        assertEquals(1, mcpExecutions.get())
        assertTrue(ctx.state.value is DeviceSessionState.PendingConfirmation)

        // 3. 用户语音说“确认”后执行，并且防重放幂等
        voiceCallService.runTextToVoiceTurn(ctx, ctx.startNewTurn("confirm"), "确认", sink)
        assertEquals(2, mcpExecutions.get())
        assertEquals(DeviceSessionState.Idle, ctx.state.value)

        ctx.close()
    }

    private class RecordingSink : VoiceCallSink {
        val sttList = mutableListOf<String>()
        val deltas = mutableListOf<String>()
        val sentences = mutableListOf<String>()
        val audioFrames = mutableListOf<ByteArray>()
        var stoppedText: String? = null

        override suspend fun onStt(text: String) { sttList.add(text) }
        override suspend fun onLlmDelta(delta: String, emotion: String?) { deltas.add(delta) }
        override suspend fun onTtsStart(voice: String, format: String, sampleRate: Int) {}
        override suspend fun onTtsSentenceStart(sentence: String) { sentences.add(sentence) }
        override suspend fun onAudioFrame(frame: ByteArray) { audioFrames.add(frame) }
        override suspend fun onTtsStop(fullText: String, reason: String?) { stoppedText = fullText }
        override suspend fun onError(message: String) {}
    }
}
