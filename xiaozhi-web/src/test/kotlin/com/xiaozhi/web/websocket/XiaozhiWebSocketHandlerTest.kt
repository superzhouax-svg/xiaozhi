package com.xiaozhi.web.websocket

import com.fasterxml.jackson.databind.ObjectMapper
import com.xiaozhi.common.config.XiaozhiProperties
import com.xiaozhi.service.VoiceCallService
import com.xiaozhi.service.VoiceCallSink
import com.xiaozhi.service.protocol.McpToolCall
import com.xiaozhi.service.protocol.SessionContext
import com.xiaozhi.service.protocol.TurnMetrics
import com.xiaozhi.web.security.DeviceRateLimiter
import com.xiaozhi.web.security.DeviceTokenService
import kotlinx.coroutines.delay
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.mockito.ArgumentCaptor
import org.mockito.Mockito.atLeastOnce
import org.mockito.Mockito.mock
import org.mockito.Mockito.verify
import org.mockito.Mockito.`when`
import org.springframework.http.HttpHeaders
import org.springframework.web.socket.BinaryMessage
import org.springframework.web.socket.CloseStatus
import org.springframework.web.socket.TextMessage
import org.springframework.web.socket.WebSocketMessage
import org.springframework.web.socket.WebSocketSession
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit

class XiaozhiWebSocketHandlerTest {

    private val objectMapper = ObjectMapper()
    private val properties = XiaozhiProperties()

    @Test
    fun `handles Device-Id handshake, live config, streaming ASR listen turn, metrics, and clean close`() {
        val turnDoneLatch = CountDownLatch(1)
        val fakeVoiceCallService = object : VoiceCallService {
            override fun beginStreamingAsr(
                sessionContext: SessionContext,
                onAutoSentenceEnd: ((String) -> Unit)?,
                onListenTimeout: (() -> Unit)?,
            ) {}

            override suspend fun finishStreamingVoiceTurn(
                sessionContext: SessionContext,
                turn: SessionContext.TurnHandle,
                fallbackUplinkFrames: List<ByteArray>,
                sink: VoiceCallSink,
            ): TurnMetrics = runVoiceTurn(sessionContext, turn, fallbackUplinkFrames, sink)

            override suspend fun runVoiceTurn(
                sessionContext: SessionContext,
                turn: SessionContext.TurnHandle,
                uplinkFrames: List<ByteArray>,
                sink: VoiceCallSink,
            ): TurnMetrics {
                sink.onStt("你好小智")
                sink.onTtsStart("longwan_v2", "opus", 16000)
                sink.onLlmDelta("你好呀！", "happy")
                sink.onTtsSentenceStart("你好呀！")
                sink.onAudioFrame(byteArrayOf(10, 20, 30))
                sink.onTtsStop("你好呀！")
                sink.onMetrics(turn.metrics)
                turnDoneLatch.countDown()
                return turn.metrics
            }

            override suspend fun runTextToVoiceTurn(
                sessionContext: SessionContext,
                turn: SessionContext.TurnHandle,
                userText: String,
                sink: VoiceCallSink,
            ): TurnMetrics = runVoiceTurn(sessionContext, turn, listOf(byteArrayOf(1)), sink)

            override suspend fun handleMcpToolCall(
                sessionContext: SessionContext,
                turn: SessionContext.TurnHandle,
                toolCall: McpToolCall,
                sink: VoiceCallSink,
            ) {}
        }

        val handler = XiaozhiWebSocketHandler(objectMapper, fakeVoiceCallService, properties)
        val session = mock(WebSocketSession::class.java)
        val headers = HttpHeaders().apply { add("Device-Id", "AA:BB:CC:11:22:33") }
        `when`(session.id).thenReturn("ws-esp32-1")
        `when`(session.isOpen).thenReturn(true)
        `when`(session.handshakeHeaders).thenReturn(headers)

        handler.afterConnectionEstablished(session)
        assertEquals(1, handler.activeSessionCount())

        handler.handleMessage(
            session,
            TextMessage("""{"type":"hello","version":1,"audio_params":{"format":"opus","sample_rate":16000,"channels":1,"frame_duration":60}}"""),
        )
        handler.handleMessage(session, TextMessage("""{"type":"config","voice":"longwan_v2"}"""))
        handler.handleMessage(session, TextMessage("""{"type":"listen","state":"start","mode":"manual"}"""))
        handler.handleMessage(session, BinaryMessage(byteArrayOf(1, 2, 3, 4)))
        handler.handleMessage(session, TextMessage("""{"type":"listen","state":"stop"}"""))

        assertTrue(turnDoneLatch.await(3, TimeUnit.SECONDS))

        val captor = ArgumentCaptor.forClass(WebSocketMessage::class.java)
        verify(session, atLeastOnce()).sendMessage(captor.capture())

        val sentTextTypes = captor.allValues
            .filterIsInstance<TextMessage>()
            .map { objectMapper.readTree(it.payload).path("type").asText() }

        assertTrue("hello" in sentTextTypes)
        assertTrue("stt" in sentTextTypes)
        assertTrue("llm" in sentTextTypes)
        assertTrue("tts" in sentTextTypes)
        assertTrue("metrics" in sentTextTypes)
        assertTrue(captor.allValues.any { it is BinaryMessage })

        handler.afterConnectionClosed(session, CloseStatus.NORMAL)
        assertEquals(0, handler.activeSessionCount())
    }

    @Test
    fun `rejects unauthorized WebSocket connection when wsTokenSecret is configured`() {
        val securedProps = XiaozhiProperties(
            security = XiaozhiProperties.SecurityProperties(wsTokenSecret = "prod-ws-secret"),
        )
        val handler = XiaozhiWebSocketHandler(
            objectMapper = objectMapper,
            voiceCallService = mock(VoiceCallService::class.java),
            properties = securedProps,
            deviceTokenService = DeviceTokenService(securedProps),
            rateLimiter = DeviceRateLimiter(securedProps),
        )
        val session = mock(WebSocketSession::class.java)
        `when`(session.id).thenReturn("ws-unauth")
        `when`(session.handshakeHeaders).thenReturn(HttpHeaders().apply { add("Device-Id", "AA:BB:CC:11:22:33") })

        handler.afterConnectionEstablished(session)
        assertEquals(0, handler.activeSessionCount())
    }

    @Test
    fun `abort cancels running turn coroutine immediately`() {
        val startedLatch = CountDownLatch(1)
        val cancelledLatch = CountDownLatch(1)
        val slowService = object : VoiceCallService {
            override fun beginStreamingAsr(
                sessionContext: SessionContext,
                onAutoSentenceEnd: ((String) -> Unit)?,
                onListenTimeout: (() -> Unit)?,
            ) {}

            override suspend fun finishStreamingVoiceTurn(
                sessionContext: SessionContext,
                turn: SessionContext.TurnHandle,
                fallbackUplinkFrames: List<ByteArray>,
                sink: VoiceCallSink,
            ): TurnMetrics = runTextToVoiceTurn(sessionContext, turn, "slow", sink)

            override suspend fun runVoiceTurn(
                sessionContext: SessionContext,
                turn: SessionContext.TurnHandle,
                uplinkFrames: List<ByteArray>,
                sink: VoiceCallSink,
            ): TurnMetrics = runTextToVoiceTurn(sessionContext, turn, "slow", sink)

            override suspend fun runTextToVoiceTurn(
                sessionContext: SessionContext,
                turn: SessionContext.TurnHandle,
                userText: String,
                sink: VoiceCallSink,
            ): TurnMetrics {
                startedLatch.countDown()
                try {
                    delay(10_000)
                } finally {
                    cancelledLatch.countDown()
                }
                return turn.metrics
            }

            override suspend fun handleMcpToolCall(
                sessionContext: SessionContext,
                turn: SessionContext.TurnHandle,
                toolCall: McpToolCall,
                sink: VoiceCallSink,
            ) {}
        }

        val handler = XiaozhiWebSocketHandler(objectMapper, slowService, properties)
        val session = mock(WebSocketSession::class.java)
        `when`(session.id).thenReturn("ws-abort-1")
        `when`(session.isOpen).thenReturn(true)
        `when`(session.handshakeHeaders).thenReturn(HttpHeaders())

        handler.afterConnectionEstablished(session)
        handler.handleMessage(session, TextMessage("""{"type":"text","content":"讲个长故事"}"""))
        assertTrue(startedLatch.await(2, TimeUnit.SECONDS))

        handler.handleMessage(session, TextMessage("""{"type":"abort","reason":"wake_word"}"""))
        assertTrue(cancelledLatch.await(1, TimeUnit.SECONDS))

        handler.afterConnectionClosed(session, CloseStatus.NORMAL)
    }
}
