package com.xiaozhi.web.controller

import com.fasterxml.jackson.databind.ObjectMapper
import com.xiaozhi.common.config.XiaozhiProperties
import com.xiaozhi.common.enums.DeviceStatus
import com.xiaozhi.common.enums.MessageRole
import com.xiaozhi.common.exception.BusinessException
import com.xiaozhi.common.exception.ErrorCode
import com.xiaozhi.service.AgentService
import com.xiaozhi.service.ChatService
import com.xiaozhi.service.DeviceService
import com.xiaozhi.service.OtaService
import com.xiaozhi.service.model.dto.CreateAgentRequest
import com.xiaozhi.service.model.dto.CreateDeviceRequest
import com.xiaozhi.service.model.dto.CreateSessionRequest
import com.xiaozhi.service.model.dto.OtaCheckRequest
import com.xiaozhi.service.model.dto.SendMessageRequest
import com.xiaozhi.service.model.vo.AgentVO
import com.xiaozhi.service.model.vo.ChatMessageVO
import com.xiaozhi.service.model.vo.ChatReplyVO
import com.xiaozhi.service.model.vo.ChatSessionVO
import com.xiaozhi.service.model.vo.DeviceVO
import com.xiaozhi.service.model.vo.FirmwareInfoVO
import com.xiaozhi.service.model.vo.OtaCheckVO
import com.xiaozhi.web.config.GlobalExceptionHandler
import com.xiaozhi.web.security.AdminAuthInterceptor
import com.xiaozhi.web.security.DeviceTokenService
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.mockito.Mockito.`when`
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.context.properties.EnableConfigurationProperties
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest
import org.springframework.context.annotation.Import
import org.springframework.http.MediaType
import org.springframework.test.context.bean.override.mockito.MockitoBean
import org.springframework.test.web.servlet.MockMvc
import org.springframework.test.web.servlet.request.MockMvcRequestBuilders.asyncDispatch
import org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get
import org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post
import org.springframework.test.web.servlet.result.MockMvcResultMatchers.content
import org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath
import org.springframework.test.web.servlet.result.MockMvcResultMatchers.request
import org.springframework.test.web.servlet.result.MockMvcResultMatchers.status
import reactor.core.publisher.Flux
import java.nio.charset.StandardCharsets
import java.time.Duration
import java.time.Instant

@WebMvcTest(
    controllers = [
        HealthController::class,
        AgentController::class,
        DeviceController::class,
        OtaController::class,
        ChatController::class,
    ],
)
@Import(GlobalExceptionHandler::class, DeviceTokenService::class, AdminAuthInterceptor::class)
@EnableConfigurationProperties(XiaozhiProperties::class)
class XiaozhiApiIntegrationTest {

    @Autowired
    private lateinit var mockMvc: MockMvc

    @Autowired
    private lateinit var objectMapper: ObjectMapper

    @MockitoBean
    private lateinit var agentService: AgentService

    @MockitoBean
    private lateinit var deviceService: DeviceService

    @MockitoBean
    private lateinit var otaService: OtaService

    @MockitoBean
    private lateinit var chatService: ChatService

    @Test
    fun `health endpoint returns UP`() {
        mockMvc.perform(get("/api/v1/health"))
            .andExpect(status().isOk)
            .andExpect(jsonPath("$.code").value(0))
            .andExpect(jsonPath("$.data.status").value("UP"))
    }

    @Test
    fun `agent, device, ota, and chat REST endpoints return unified ApiResponse`() {
        val now = Instant.now()
        val agentReq = CreateAgentRequest(
            name = "小智助手",
            description = "默认语音助手",
            systemPrompt = "你是贴心的硬件语音助手小智。",
        )
        `when`(agentService.createAgent(agentReq)).thenReturn(
            AgentVO(
                id = 1L,
                name = "小智助手",
                description = "默认语音助手",
                systemPrompt = "你是贴心的硬件语音助手小智。",
                llmModel = "gpt-4o-mini",
                ttsVoice = "xiaozhi-default",
                asrModel = "whisper-1",
                enabled = true,
                createdAt = now,
                updatedAt = now,
            ),
        )

        mockMvc.perform(
            post("/api/v1/agents")
                .contentType(MediaType.APPLICATION_JSON)
                .content(objectMapper.writeValueAsString(agentReq)),
        )
            .andExpect(status().isCreated)
            .andExpect(jsonPath("$.code").value(0))
            .andExpect(jsonPath("$.data.id").value(1))

        val deviceReq = CreateDeviceRequest(
            deviceName = "书房小智",
            macAddress = "AA:BB:CC:11:22:33",
            agentId = 1L,
        )
        `when`(deviceService.registerDevice(deviceReq)).thenReturn(
            DeviceVO(
                id = 10L,
                deviceName = "书房小智",
                macAddress = "AA:BB:CC:11:22:33",
                boardType = "esp32-s3",
                firmwareVersion = "1.0.0",
                agentId = 1L,
                status = DeviceStatus.INACTIVE,
                lastSeenAt = null,
                createdAt = now,
                updatedAt = now,
            ),
        )

        mockMvc.perform(
            post("/api/v1/devices")
                .contentType(MediaType.APPLICATION_JSON)
                .content(objectMapper.writeValueAsString(deviceReq)),
        )
            .andExpect(status().isCreated)
            .andExpect(jsonPath("$.data.macAddress").value("AA:BB:CC:11:22:33"))

        val otaReq = OtaCheckRequest(macAddress = "AA:BB:CC:11:22:33", currentVersion = "1.0.0")
        `when`(otaService.checkUpdate(otaReq)).thenReturn(
            OtaCheckVO(
                serverTime = now.toEpochMilli(),
                websocketUrl = "ws://localhost:8080/ws/xiaozhi",
                firmware = FirmwareInfoVO("1.0.0", "1.2.0", true, false, "https://example.com/fw.bin"),
                deviceRegistered = true,
                activationCode = null,
            ),
        )

        mockMvc.perform(
            post("/api/v1/ota/check")
                .contentType(MediaType.APPLICATION_JSON)
                .content(objectMapper.writeValueAsString(otaReq)),
        )
            .andExpect(status().isOk)
            .andExpect(jsonPath("$.data.firmware.hasUpdate").value(true))

        // 验证官方 xiaozhi-esp32 顶层 /ota 协议格式
        mockMvc.perform(
            post("/ota")
                .header("Device-Id", "AA:BB:CC:11:22:33")
                .contentType(MediaType.APPLICATION_JSON)
                .content("""{"application":{"version":"1.0.0"},"board":{"type":"esp32-s3"}}"""),
        )
            .andExpect(status().isOk)
            .andExpect(jsonPath("$.websocket.url").value("ws://localhost:8080/ws/xiaozhi"))
            .andExpect(jsonPath("$.firmware.version").value("1.2.0"))

        val sessionReq = CreateSessionRequest(deviceId = 10L, title = "语音通话")
        `when`(chatService.createSession(sessionReq)).thenReturn(
            ChatSessionVO(100L, "sess-001", 10L, 1L, "语音通话", now, now),
        )
        mockMvc.perform(
            post("/api/v1/chat/sessions")
                .contentType(MediaType.APPLICATION_JSON)
                .content(objectMapper.writeValueAsString(sessionReq)),
        )
            .andExpect(status().isCreated)
            .andExpect(jsonPath("$.data.sessionKey").value("sess-001"))

        val msgReq = SendMessageRequest(content = "你好小智")
        `when`(chatService.sendMessage("sess-001", msgReq)).thenReturn(
            ChatReplyVO(
                sessionKey = "sess-001",
                userMessage = ChatMessageVO(1L, 100L, MessageRole.USER, "你好小智", now),
                assistantMessage = ChatMessageVO(2L, 100L, MessageRole.ASSISTANT, "你好！", now),
            ),
        )
        mockMvc.perform(
            post("/api/v1/chat/sessions/sess-001/messages")
                .contentType(MediaType.APPLICATION_JSON)
                .content(objectMapper.writeValueAsString(msgReq)),
        )
            .andExpect(status().isOk)
            .andExpect(jsonPath("$.data.assistantMessage.content").value("你好！"))
    }

    @Test
    fun `chat SSE stream endpoint emits delta and done events`() {
        val msgReq = SendMessageRequest(content = "用语音打个招呼")
        `when`(chatService.streamMessage("sess-001", msgReq))
            .thenReturn(Flux.just("你好，", "我是小智！").delayElements(Duration.ofMillis(10)))

        val sseMvcResult = mockMvc.perform(
            post("/api/v1/chat/sessions/sess-001/stream")
                .contentType(MediaType.APPLICATION_JSON)
                .accept(MediaType.TEXT_EVENT_STREAM)
                .content(objectMapper.writeValueAsString(msgReq)),
        )
            .andExpect(request().asyncStarted())
            .andReturn()

        val sseBody = mockMvc.perform(asyncDispatch(sseMvcResult))
            .andExpect(status().isOk)
            .andExpect(content().contentTypeCompatibleWith(MediaType.TEXT_EVENT_STREAM))
            .andReturn()
            .response
            .getContentAsString(StandardCharsets.UTF_8)

        assertTrue(sseBody.contains("event:delta"))
        assertTrue(sseBody.contains("你好，"))
        assertTrue(sseBody.contains("event:done"))
    }

    @Test
    fun `validation error and business exception map to unified error responses`() {
        mockMvc.perform(
            post("/api/v1/devices")
                .contentType(MediaType.APPLICATION_JSON)
                .content("""{"deviceName":"","macAddress":""}"""),
        )
            .andExpect(status().isBadRequest)
            .andExpect(jsonPath("$.code").value(10001))

        `when`(deviceService.getDeviceById(999L)).thenThrow(BusinessException(ErrorCode.DEVICE_NOT_FOUND))
        mockMvc.perform(get("/api/v1/devices/999"))
            .andExpect(status().isNotFound)
            .andExpect(jsonPath("$.code").value(20001))
    }
}
