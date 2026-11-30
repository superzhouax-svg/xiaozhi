package com.xiaozhi.service.impl

import com.xiaozhi.common.config.XiaozhiProperties
import com.xiaozhi.common.enums.MessageRole
import com.xiaozhi.dao.entity.ChatMessageEntity
import com.xiaozhi.dao.mapper.AgentMapper
import com.xiaozhi.dao.mapper.ChatMessageMapper
import com.xiaozhi.dao.mapper.ChatSessionMapper
import com.xiaozhi.dao.mapper.DeviceMapper
import com.xiaozhi.service.VoiceCallService
import com.xiaozhi.service.VoiceCallSink
import com.xiaozhi.service.ai.asr.AsrProvider
import com.xiaozhi.service.ai.audio.AudioFramePacer
import com.xiaozhi.service.ai.audio.OpusAudioDefaults
import com.xiaozhi.service.ai.audio.OpusStreamDecoder
import com.xiaozhi.service.ai.audio.OpusStreamEncoder
import com.xiaozhi.service.ai.audio.PcmFrameSlicer
import com.xiaozhi.service.ai.llm.LlmChatRequest
import com.xiaozhi.service.ai.llm.LlmMessage
import com.xiaozhi.service.ai.llm.LlmProvider
import com.xiaozhi.service.ai.mcp.McpToolExecutor
import com.xiaozhi.service.ai.pipeline.SentenceStreamSplitter
import com.xiaozhi.service.ai.tts.TtsProvider
import com.xiaozhi.service.protocol.DeviceSessionState
import com.xiaozhi.service.protocol.McpToolCall
import com.xiaozhi.service.protocol.SessionContext
import com.xiaozhi.service.protocol.TurnMetrics
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineName
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flowOf
import kotlinx.coroutines.flow.onEach
import kotlinx.coroutines.joinAll
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import org.slf4j.LoggerFactory
import org.springframework.stereotype.Service
import java.io.ByteArrayOutputStream
import java.time.Instant

@Service
class VoiceCallServiceImpl(
    private val deviceMapper: DeviceMapper,
    private val agentMapper: AgentMapper,
    private val sessionMapper: ChatSessionMapper,
    private val messageMapper: ChatMessageMapper,
    private val asrProvider: AsrProvider,
    private val llmProvider: LlmProvider,
    private val ttsProvider: TtsProvider,
    private val mcpToolExecutor: McpToolExecutor,
    private val properties: XiaozhiProperties,
) : VoiceCallService {

    private val log = LoggerFactory.getLogger(javaClass)

    companion object {
        private const val SENTENCE_CHANNEL_CAPACITY = 8
        private const val AUDIO_FRAME_CHANNEL_CAPACITY = 64
        private const val FILLER_PHRASE = "正在查询，请稍等。"
        private val CONFIRM_KEYWORDS = setOf("确认", "好的", "可以", "执行", "是的", "确定")
        private val CANCEL_KEYWORDS = setOf("取消", "算了", "不用了", "不要")
        private const val VOICE_SYSTEM_PROMPT =
            "你是小智，正在通过 ESP32 硬件与用户进行实时语音通话。请使用自然、亲切、简短的口语化中文回复，避免输出 Markdown 符号或长列表。"
    }

    override suspend fun runVoiceTurn(
        sessionContext: SessionContext,
        turn: SessionContext.TurnHandle,
        uplinkFrames: List<ByteArray>,
        sink: VoiceCallSink,
    ): TurnMetrics {
        if (uplinkFrames.isEmpty()) {
            sessionContext.transitionTo(DeviceSessionState.Idle)
            return turn.metrics
        }

        val audioParams = sessionContext.audioParams
        val sampleRate = audioParams.sampleRate.takeIf { it > 0 } ?: OpusAudioDefaults.SAMPLE_RATE
        val inputFormat = audioParams.resolvedInputFormat()

        val pcmBytes = if (inputFormat == "opus") {
            val decoder = OpusStreamDecoder(
                sampleRate = sampleRate,
                channels = audioParams.channels,
                frameDurationMs = audioParams.frameDuration,
            )
            decoder.decodeOpusFrames(uplinkFrames)
        } else {
            val out = ByteArrayOutputStream()
            uplinkFrames.forEach { out.write(it) }
            out.toByteArray()
        }

        val recognizedText = asrProvider.transcribe(
            audioBytes = pcmBytes,
            format = "pcm",
            sampleRate = sampleRate,
            language = properties.ai.asr.language,
        ).trim()

        turn.metrics.markT1AsrDone()

        if (recognizedText.isEmpty()) {
            log.debug("ASR returned empty transcript for turn={}", turn.turnId)
            sessionContext.transitionTo(DeviceSessionState.Idle)
            return turn.metrics
        }

        sink.onStt(recognizedText)
        return runTextToVoiceTurn(sessionContext, turn, recognizedText, sink)
    }

    override suspend fun runTextToVoiceTurn(
        sessionContext: SessionContext,
        turn: SessionContext.TurnHandle,
        userText: String,
        sink: VoiceCallSink,
    ): TurnMetrics {
        val cleaned = userText.trim()
        if (cleaned.isEmpty()) {
            sessionContext.transitionTo(DeviceSessionState.Idle)
            return turn.metrics
        }

        // 若处于副作用 MCP 工具二次确认态，优先处理用户确认/取消指令
        val pendingState = sessionContext.state.value as? DeviceSessionState.PendingConfirmation
        if (pendingState != null) {
            handleConfirmationReply(sessionContext, turn, pendingState, cleaned, sink)
            return turn.metrics
        }

        sessionContext.transitionTo(DeviceSessionState.Thinking(turn.turnId))
        val context = resolveVoiceContext(sessionContext.chatSessionKey, sessionContext.macAddress, cleaned)

        val tokenFlow = llmProvider.streamChatFlow(context.llmRequest)
        val fullReply = executeThreeCoroutinePipeline(
            sessionContext = sessionContext,
            turn = turn,
            ttsVoice = context.ttsVoice,
            tokenFlow = tokenFlow,
            sink = sink,
        )

        if (context.sessionId != null && fullReply.isNotEmpty()) {
            persistAssistantMessage(context.sessionId, fullReply)
        }

        log.info("Voice turn completed: {}", turn.metrics.summary())
        return turn.metrics
    }

    override suspend fun handleMcpToolCall(
        sessionContext: SessionContext,
        turn: SessionContext.TurnHandle,
        toolCall: McpToolCall,
        sink: VoiceCallSink,
    ) {
        if (toolCall.hasSideEffect) {
            val idempotencyKey = "${sessionContext.wsSessionId}:${toolCall.callId}:${toolCall.toolName}"
            val confirmPrompt = toolCall.confirmationPrompt
                ?: "即将执行${toolCall.toolName}操作，请说“确认”继续，或说“取消”放弃。"
            sessionContext.transitionTo(
                DeviceSessionState.PendingConfirmation(
                    turnId = turn.turnId,
                    idempotencyKey = idempotencyKey,
                    toolCall = toolCall,
                ),
            )
            executeThreeCoroutinePipeline(
                sessionContext = sessionContext,
                turn = turn,
                ttsVoice = properties.ai.tts.defaultVoice,
                tokenFlow = flowOf(confirmPrompt),
                sink = sink,
                resetToIdleOnFinish = false,
            )
            return
        }

        // 无副作用工具查询：先注入防冷场垫话，同时异步执行工具并播报结果
        executeMcpWithFiller(sessionContext, turn, toolCall, FILLER_PHRASE, sink)
    }

    private suspend fun handleConfirmationReply(
        sessionContext: SessionContext,
        turn: SessionContext.TurnHandle,
        pending: DeviceSessionState.PendingConfirmation,
        userText: String,
        sink: VoiceCallSink,
    ) {
        val isConfirmed = CONFIRM_KEYWORDS.any { userText.contains(it) }
        val isCancelled = CANCEL_KEYWORDS.any { userText.contains(it) }

        when {
            isConfirmed -> {
                if (!sessionContext.markIdempotencyExecuted(pending.idempotencyKey)) {
                    executeThreeCoroutinePipeline(
                        sessionContext = sessionContext,
                        turn = turn,
                        ttsVoice = properties.ai.tts.defaultVoice,
                        tokenFlow = flowOf("该操作已执行过，无需重复确认。"),
                        sink = sink,
                    )
                    return
                }
                executeMcpWithFiller(sessionContext, turn, pending.toolCall, "好的，正在为您执行，请稍等。", sink)
            }

            isCancelled -> {
                sessionContext.transitionTo(DeviceSessionState.Idle)
                executeThreeCoroutinePipeline(
                    sessionContext = sessionContext,
                    turn = turn,
                    ttsVoice = properties.ai.tts.defaultVoice,
                    tokenFlow = flowOf("好的，已为您取消操作。"),
                    sink = sink,
                )
            }

            else -> {
                executeThreeCoroutinePipeline(
                    sessionContext = sessionContext,
                    turn = turn,
                    ttsVoice = properties.ai.tts.defaultVoice,
                    tokenFlow = flowOf("我没有听清，请说“确认”执行，或说“取消”放弃。"),
                    sink = sink,
                    resetToIdleOnFinish = false,
                )
            }
        }
    }

    private suspend fun executeMcpWithFiller(
        sessionContext: SessionContext,
        turn: SessionContext.TurnHandle,
        toolCall: McpToolCall,
        fillerPhrase: String,
        sink: VoiceCallSink,
    ) {
        val fillerAndResultFlow = kotlinx.coroutines.flow.flow {
            emit(fillerPhrase)
            val toolResult = mcpToolExecutor.execute(toolCall)
            emit(toolResult)
        }
        executeThreeCoroutinePipeline(
            sessionContext = sessionContext,
            turn = turn,
            ttsVoice = properties.ai.tts.defaultVoice,
            tokenFlow = fillerAndResultFlow,
            sink = sink,
        )
    }

    /**
     * 核心三协程有界 Channel 流水线：
     * Coroutine 1: LLM SSE 流式拉取 + 首句激进切句 -> sentenceChannel (有界)
     * Coroutine 2: TTS 流式合成 + Concentus 60ms Opus 编码 (或 PCM 60ms 切帧) -> audioChannel (有界)
     * Coroutine 3: 60ms nanoTime 匀速发包器 -> Binary 帧下发
     */
    private suspend fun executeThreeCoroutinePipeline(
        sessionContext: SessionContext,
        turn: SessionContext.TurnHandle,
        ttsVoice: String,
        tokenFlow: Flow<String>,
        sink: VoiceCallSink,
        resetToIdleOnFinish: Boolean = true,
    ): String {
        val audioParams = sessionContext.audioParams
        val sampleRate = audioParams.sampleRate.takeIf { it > 0 } ?: OpusAudioDefaults.SAMPLE_RATE
        val outputFormat = audioParams.resolvedOutputFormat()
        val frameDurationMs = audioParams.frameDuration.takeIf { it > 0 } ?: OpusAudioDefaults.FRAME_DURATION_MS

        val sentenceChannel = turn.registerChannel(Channel<String>(capacity = SENTENCE_CHANNEL_CAPACITY))
        val audioChannel = turn.registerChannel(Channel<ByteArray>(capacity = AUDIO_FRAME_CHANNEL_CAPACITY))
        val fullReply = StringBuilder()

        sink.onTtsStart(ttsVoice, outputFormat, sampleRate)

        try {
            coroutineScope {
                // 协程 1：LLM SSE 流式拉取 + 首句激进切句
                val llmJob = launch(CoroutineName("turn-llm-${turn.turnId}")) {
                    try {
                        val instrumentedTokens = tokenFlow.onEach { delta ->
                            if (delta.isNotEmpty()) {
                                turn.metrics.markT2LlmFirstToken()
                                fullReply.append(delta)
                                sink.onLlmDelta(delta)
                            }
                        }
                        SentenceStreamSplitter.splitFlow(instrumentedTokens).collect { sentence ->
                            sentenceChannel.send(sentence)
                        }
                    } finally {
                        sentenceChannel.close()
                    }
                }

                // 协程 2：TTS 流式合成 + Concentus Opus 60ms 编码（或 PCM 60ms 切帧）
                val ttsJob = launch(CoroutineName("turn-tts-${turn.turnId}")) {
                    val opusEncoder = if (outputFormat == "opus") {
                        OpusStreamEncoder(
                            sampleRate = sampleRate,
                            channels = audioParams.channels,
                            frameDurationMs = frameDurationMs,
                        )
                    } else {
                        null
                    }
                    val pcmSlicer = if (outputFormat != "opus") {
                        PcmFrameSlicer(
                            sampleRate = sampleRate,
                            channels = audioParams.channels,
                            frameDurationMs = frameDurationMs,
                        )
                    } else {
                        null
                    }

                    try {
                        for (sentence in sentenceChannel) {
                            sink.onTtsSentenceStart(sentence)
                            ttsProvider.synthesizeFlow(
                                text = sentence,
                                voice = ttsVoice,
                                format = "pcm",
                                sampleRate = sampleRate,
                            ).collect { pcmChunk ->
                                val frames = opusEncoder?.encodePcmChunk(pcmChunk)
                                    ?: pcmSlicer!!.slice(pcmChunk)
                                for (frame in frames) {
                                    audioChannel.send(frame)
                                }
                            }
                            opusEncoder?.flush()?.let { tail -> audioChannel.send(tail) }
                            pcmSlicer?.flush()?.let { tail -> audioChannel.send(tail) }
                        }
                    } finally {
                        audioChannel.close()
                    }
                }

                // 协程 3：60ms nanoTime 漂移校准匀速发包器
                val pacerJob = launch(CoroutineName("turn-pacer-${turn.turnId}")) {
                    val pacer = AudioFramePacer(frameDurationMs = frameDurationMs.toLong())
                    pacer.pace(
                        channel = audioChannel,
                        onFirstFrameSent = {
                            turn.metrics.markT3FirstAudioFrame()
                            if (resetToIdleOnFinish) {
                                sessionContext.transitionTo(DeviceSessionState.Speaking(turn.turnId))
                            }
                        },
                    ) { frame ->
                        sink.onAudioFrame(frame)
                    }
                }

                joinAll(llmJob, ttsJob, pacerJob)
            }

            val finalText = fullReply.toString().trim()
            sink.onTtsStop(finalText)
            if (resetToIdleOnFinish) {
                sessionContext.transitionTo(DeviceSessionState.Idle)
            }
            return finalText
        } catch (ex: CancellationException) {
            log.debug("Three-coroutine pipeline cancelled for turn={}", turn.turnId)
            throw ex
        }
    }

    private suspend fun resolveVoiceContext(
        sessionKey: String?,
        macAddress: String?,
        userText: String,
    ): VoiceTurnContext = withContext(Dispatchers.IO) {
        var sessionId: Long? = null
        var history: List<LlmMessage> = emptyList()
        var model = properties.ai.llm.defaultModel
        var systemPrompt = VOICE_SYSTEM_PROMPT
        var ttsVoice = properties.ai.tts.defaultVoice

        if (!sessionKey.isNullOrBlank() || !macAddress.isNullOrBlank()) {
            try {
                val session = sessionKey?.takeIf { it.isNotBlank() }?.let { sessionMapper.selectBySessionKey(it) }
                val device = macAddress?.takeIf { it.isNotBlank() }?.let {
                    deviceMapper.selectByMacAddress(it.trim().uppercase())
                }
                val agentId = session?.agentId ?: device?.agentId
                val agent = agentId?.let { agentMapper.selectById(it) }

                if (agent != null) {
                    model = agent.llmModel
                    systemPrompt = agent.systemPrompt
                    ttsVoice = agent.ttsVoice
                }

                sessionId = session?.id
                if (sessionId != null) {
                    history = messageMapper
                        .selectRecentBySessionIdDesc(sessionId, properties.ai.maxContextMessages)
                        .asReversed()
                        .map { LlmMessage(role = it.role.name.lowercase(), content = it.content) }

                    val now = Instant.now()
                    messageMapper.insert(
                        ChatMessageEntity(
                            sessionId = sessionId,
                            role = MessageRole.USER,
                            content = userText,
                            createdAt = now,
                            updatedAt = now,
                        ),
                    )
                }
            } catch (ex: Exception) {
                log.warn("Database unavailable during voice turn; proceeding in stateless mode: {}", ex.message)
                sessionId = null
                history = emptyList()
            }
        }

        VoiceTurnContext(
            sessionId = sessionId,
            ttsVoice = ttsVoice,
            llmRequest = LlmChatRequest(
                model = model,
                systemPrompt = systemPrompt,
                history = history,
                userInput = userText,
                temperature = properties.ai.llm.temperature,
            ),
        )
    }

    private suspend fun persistAssistantMessage(sessionId: Long, fullText: String) = withContext(Dispatchers.IO) {
        try {
            val now = Instant.now()
            messageMapper.insert(
                ChatMessageEntity(
                    sessionId = sessionId,
                    role = MessageRole.ASSISTANT,
                    content = fullText,
                    createdAt = now,
                    updatedAt = now,
                ),
            )
        } catch (ex: Exception) {
            log.warn("Failed to persist voice reply for sessionId={}: {}", sessionId, ex.message)
        }
    }

    private data class VoiceTurnContext(
        val sessionId: Long?,
        val ttsVoice: String,
        val llmRequest: LlmChatRequest,
    )
}
