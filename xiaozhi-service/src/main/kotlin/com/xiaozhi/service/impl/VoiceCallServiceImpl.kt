package com.xiaozhi.service.impl

import com.xiaozhi.common.config.XiaozhiProperties
import com.xiaozhi.common.enums.MessageRole
import com.xiaozhi.dao.entity.ChatMessageEntity
import com.xiaozhi.dao.entity.ChatSessionEntity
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
import com.xiaozhi.service.ai.llm.LlmStreamEvent
import com.xiaozhi.service.ai.mcp.McpToolExecutor
import com.xiaozhi.service.ai.memory.ConversationMemoryStore
import com.xiaozhi.service.ai.pipeline.EmotionTagParser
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
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.flowOf
import kotlinx.coroutines.joinAll
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import org.slf4j.LoggerFactory
import org.springframework.stereotype.Service
import java.io.ByteArrayOutputStream
import java.time.Instant
import java.util.UUID
import java.util.concurrent.atomic.AtomicLong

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
    private val memoryStore: ConversationMemoryStore,
    private val properties: XiaozhiProperties,
) : VoiceCallService {

    private val log = LoggerFactory.getLogger(javaClass)
    private val dbBackoffUntilNanos = AtomicLong(0L)

    companion object {
        private const val DB_BACKOFF_NANOS = 30_000_000_000L
        private const val SENTENCE_CHANNEL_CAPACITY = 8
        private const val AUDIO_FRAME_CHANNEL_CAPACITY = 64
        private const val FILLER_PHRASE = "正在查询，请稍等。"
        private const val ERROR_FALLBACK_SPEECH = "不好意思，网络开了个小差，请再说一次。"
        private val CONFIRM_KEYWORDS = setOf("确认", "好的", "可以", "执行", "是的", "确定")
        private val CANCEL_KEYWORDS = setOf("取消", "算了", "不用了", "不要")
        private const val VOICE_SYSTEM_PROMPT =
            "你是小智，正在通过 ESP32 硬件与用户进行实时语音通话。请用自然、亲切、简短的口语化中文回复，避免输出 Markdown 或长列表。" +
                "请在每次回复最开头附带一个情绪标签（如 [happy]、[thinking]、[surprised]、[sad]、[neutral]）。"
    }

    override fun beginStreamingAsr(
        sessionContext: SessionContext,
        onAutoSentenceEnd: ((String) -> Unit)?,
        onListenTimeout: (() -> Unit)?,
    ) {
        val audioParams = sessionContext.audioParams
        val sampleRate = audioParams.sampleRate.takeIf { it > 0 } ?: OpusAudioDefaults.SAMPLE_RATE
        val inputFormat = audioParams.resolvedInputFormat()
        val decoder = if (inputFormat == "opus") {
            OpusStreamDecoder(
                sampleRate = sampleRate,
                channels = audioParams.channels,
                frameDurationMs = audioParams.frameDuration,
            )
        } else {
            null
        }

        // 1. 同步预创建有界音频帧 Channel，确保 listen(start) 后前 200ms 音频零丢帧
        val handle = sessionContext.prepareStreamingAsr(decoder)

        // 2. 异步建连流式 ASR 并顺序消费预缓存与实时音频帧
        handle.feederJob = sessionContext.sessionScope.launch(CoroutineName("asr-feeder-${sessionContext.wsSessionId}")) {
            try {
                val asrSession = asrProvider.openStreamingSession(
                    sampleRate = sampleRate,
                    language = properties.ai.asr.language,
                    onAutoSentenceEnd = onAutoSentenceEnd,
                )
                handle.completeSession(asrSession)

                for (frame in handle.channel()) {
                    val pcm = handle.opusDecoder?.decodeOpusFrame(frame) ?: frame
                    if (pcm.isNotEmpty()) {
                        asrSession.sendPcmChunk(pcm)
                    }
                }
            } catch (ex: CancellationException) {
                handle.failSession(ex)
                throw ex
            } catch (ex: Exception) {
                handle.failSession(ex)
                log.warn("Streaming ASR session failed for wsSessionId={}: {}", sessionContext.wsSessionId, ex.message)
            }
        }

        // 3. 单次收音最大时长看门狗（防 ESP32 断网导致上游 ASR 空挂计费）
        val maxListenMs = properties.ai.asr.maxListenSeconds.coerceAtLeast(5L) * 1000L
        handle.watchdogJob = sessionContext.sessionScope.launch(CoroutineName("asr-watchdog-${sessionContext.wsSessionId}")) {
            delay(maxListenMs)
            if (sessionContext.currentStreamingAsr() === handle && sessionContext.state.value is DeviceSessionState.Listening) {
                log.warn("Max listen duration ({}s) exceeded for wsSessionId={}; cancelling ASR", properties.ai.asr.maxListenSeconds, sessionContext.wsSessionId)
                sessionContext.cancelStreamingAsr()
                sessionContext.resetUplinkAudio()
                sessionContext.transitionTo(DeviceSessionState.Idle)
                onListenTimeout?.invoke()
            }
        }
    }

    override suspend fun finishStreamingVoiceTurn(
        sessionContext: SessionContext,
        turn: SessionContext.TurnHandle,
        fallbackUplinkFrames: List<ByteArray>,
        sink: VoiceCallSink,
    ): TurnMetrics {
        val activeAsr = sessionContext.detachStreamingAsr()
        if (activeAsr == null) {
            return runVoiceTurn(sessionContext, turn, fallbackUplinkFrames, sink)
        }

        val recognizedText = try {
            activeAsr.closeFramesAndJoinFeeder()
            val asrSession = activeAsr.awaitSession()
            asrSession.finishAndAwaitTranscript().trim()
        } catch (ex: CancellationException) {
            activeAsr.cancel()
            throw ex
        } catch (ex: Exception) {
            log.warn("Streaming ASR failed for turn={}: {}", turn.turnId, ex.message)
            speakFallbackError(sessionContext, turn, sink)
            return turn.metrics
        }

        turn.metrics.markT1AsrDone()
        if (recognizedText.isEmpty()) {
            sessionContext.transitionTo(DeviceSessionState.Idle)
            return turn.metrics
        }

        sink.onStt(recognizedText)
        return runTextToVoiceTurn(sessionContext, turn, recognizedText, sink)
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

        val recognizedText = try {
            asrProvider.transcribe(
                audioBytes = pcmBytes,
                format = "pcm",
                sampleRate = sampleRate,
                language = properties.ai.asr.language,
            ).trim()
        } catch (ex: CancellationException) {
            throw ex
        } catch (ex: Exception) {
            log.warn("ASR failed for turn={}: {}", turn.turnId, ex.message)
            speakFallbackError(sessionContext, turn, sink)
            return turn.metrics
        }

        turn.metrics.markT1AsrDone()
        if (recognizedText.isEmpty()) {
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

        val pendingState = sessionContext.state.value as? DeviceSessionState.PendingConfirmation
        if (pendingState != null) {
            handleConfirmationReply(sessionContext, turn, pendingState, cleaned, sink)
            sink.onMetrics(turn.metrics)
            return turn.metrics
        }

        sessionContext.transitionTo(DeviceSessionState.Thinking(turn.turnId))
        val context = resolveVoiceContext(sessionContext, cleaned)

        val capturedToolCalls = mutableListOf<McpToolCall>()
        val textFlow = flow {
            llmProvider.streamChatEvents(context.llmRequest).collect { event ->
                when (event) {
                    is LlmStreamEvent.TextDelta -> emit(event.text)
                    is LlmStreamEvent.ToolCallRequested -> capturedToolCalls.add(event.toolCall)
                }
            }
        }

        val fullReply = try {
            executeThreeCoroutinePipeline(
                sessionContext = sessionContext,
                turn = turn,
                ttsVoice = context.ttsVoice,
                tokenFlow = textFlow,
                sink = sink,
                resetToIdleOnFinish = true,
                suppressEmptyStop = true,
            )
        } catch (ex: CancellationException) {
            throw ex
        } catch (ex: Exception) {
            log.warn("Voice pipeline failed for turn={}: {}", turn.turnId, ex.message)
            speakFallbackError(sessionContext, turn, sink)
            return turn.metrics
        }

        if (capturedToolCalls.isNotEmpty()) {
            handleMcpToolCall(sessionContext, turn, capturedToolCalls.first(), sink)
            sink.onMetrics(turn.metrics)
            return turn.metrics
        }

        if (fullReply.isNotEmpty()) {
            memoryStore.appendTurn(
                memoryKey = sessionContext.memoryKey(),
                userText = cleaned,
                assistantText = fullReply,
                maxMessages = properties.ai.maxContextMessages,
            )
            if (context.sessionId != null) {
                persistAssistantMessage(context.sessionId, fullReply)
            }
        }

        sink.onMetrics(turn.metrics)
        log.info("Voice turn completed: {}", turn.metrics.summary())
        return turn.metrics
    }

    override suspend fun handleMcpToolCall(
        sessionContext: SessionContext,
        turn: SessionContext.TurnHandle,
        toolCall: McpToolCall,
        sink: VoiceCallSink,
    ) {
        val ttsVoice = resolveVoiceName(sessionContext)
        if (toolCall.hasSideEffect) {
            val idempotencyKey = "${sessionContext.wsSessionId}:${toolCall.callId}:${toolCall.toolName}"
            val confirmPrompt = toolCall.confirmationPrompt
                ?: "[thinking]即将执行${toolCall.toolName}操作，请说“确认”继续，或说“取消”放弃。"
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
                ttsVoice = ttsVoice,
                tokenFlow = flowOf(confirmPrompt),
                sink = sink,
                resetToIdleOnFinish = false,
            )
            return
        }

        executeMcpWithFiller(sessionContext, turn, toolCall, "[thinking]$FILLER_PHRASE", ttsVoice, sink)
    }

    private suspend fun handleConfirmationReply(
        sessionContext: SessionContext,
        turn: SessionContext.TurnHandle,
        pending: DeviceSessionState.PendingConfirmation,
        userText: String,
        sink: VoiceCallSink,
    ) {
        val ttsVoice = resolveVoiceName(sessionContext)
        val isConfirmed = CONFIRM_KEYWORDS.any { userText.contains(it) }
        val isCancelled = CANCEL_KEYWORDS.any { userText.contains(it) }

        when {
            isConfirmed -> {
                if (!sessionContext.markIdempotencyExecuted(pending.idempotencyKey)) {
                    executeThreeCoroutinePipeline(
                        sessionContext = sessionContext,
                        turn = turn,
                        ttsVoice = ttsVoice,
                        tokenFlow = flowOf("[neutral]该操作已执行过，无需重复确认。"),
                        sink = sink,
                    )
                    return
                }
                executeMcpWithFiller(sessionContext, turn, pending.toolCall, "[happy]好的，正在为您执行，请稍等。", ttsVoice, sink)
            }

            isCancelled -> {
                sessionContext.transitionTo(DeviceSessionState.Idle)
                executeThreeCoroutinePipeline(
                    sessionContext = sessionContext,
                    turn = turn,
                    ttsVoice = ttsVoice,
                    tokenFlow = flowOf("[neutral]好的，已为您取消操作。"),
                    sink = sink,
                )
            }

            else -> {
                executeThreeCoroutinePipeline(
                    sessionContext = sessionContext,
                    turn = turn,
                    ttsVoice = ttsVoice,
                    tokenFlow = flowOf("[thinking]我没有听清，请说“确认”执行，或说“取消”放弃。"),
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
        ttsVoice: String,
        sink: VoiceCallSink,
    ) {
        val isDeviceTool = sessionContext.discoveredDeviceTools.any { it.name == toolCall.toolName }
        val deviceInvoker = sessionContext.deviceMcpInvoker

        val fillerAndResultFlow = flow {
            emit(fillerPhrase)
            val toolResult = if (isDeviceTool && deviceInvoker != null) {
                deviceInvoker(toolCall)
            } else {
                mcpToolExecutor.execute(toolCall)
            }
            emit(toolResult)
        }
        val spoken = executeThreeCoroutinePipeline(
            sessionContext = sessionContext,
            turn = turn,
            ttsVoice = ttsVoice,
            tokenFlow = fillerAndResultFlow,
            sink = sink,
        )
        if (spoken.isNotEmpty()) {
            memoryStore.appendTurn(
                memoryKey = sessionContext.memoryKey(),
                userText = "执行工具 ${toolCall.toolName}",
                assistantText = spoken,
                maxMessages = properties.ai.maxContextMessages,
            )
        }
    }

    private suspend fun executeThreeCoroutinePipeline(
        sessionContext: SessionContext,
        turn: SessionContext.TurnHandle,
        ttsVoice: String,
        tokenFlow: Flow<String>,
        sink: VoiceCallSink,
        resetToIdleOnFinish: Boolean = true,
        suppressEmptyStop: Boolean = false,
    ): String {
        val audioParams = sessionContext.audioParams
        val sampleRate = audioParams.sampleRate.takeIf { it > 0 } ?: OpusAudioDefaults.SAMPLE_RATE
        val outputFormat = audioParams.resolvedOutputFormat()
        val frameDurationMs = audioParams.frameDuration.takeIf { it > 0 } ?: OpusAudioDefaults.FRAME_DURATION_MS

        val sentenceChannel = turn.registerChannel(Channel<String>(capacity = SENTENCE_CHANNEL_CAPACITY))
        val audioChannel = turn.registerChannel(Channel<ByteArray>(capacity = AUDIO_FRAME_CHANNEL_CAPACITY))
        val fullReply = StringBuilder()
        var ttsStarted = false

        try {
            coroutineScope {
                val llmJob = launch(CoroutineName("turn-llm-${turn.turnId}")) {
                    val emotionParser = EmotionTagParser()
                    try {
                        val cleanTokenFlow = flow {
                            tokenFlow.collect { rawChunk ->
                                val parsed = emotionParser.feed(rawChunk)
                                if (parsed.emotion != null || parsed.textDelta.isNotEmpty()) {
                                    if (!ttsStarted) {
                                        ttsStarted = true
                                        sink.onTtsStart(ttsVoice, outputFormat, sampleRate)
                                    }
                                    turn.metrics.markT2LlmFirstToken()
                                    if (parsed.textDelta.isNotEmpty()) {
                                        fullReply.append(parsed.textDelta)
                                    }
                                    sink.onLlmDelta(parsed.textDelta, parsed.emotion)
                                    if (parsed.textDelta.isNotEmpty()) {
                                        emit(parsed.textDelta)
                                    }
                                }
                            }
                            val tail = emotionParser.flush()
                            if (tail.textDelta.isNotEmpty()) {
                                if (!ttsStarted) {
                                    ttsStarted = true
                                    sink.onTtsStart(ttsVoice, outputFormat, sampleRate)
                                }
                                turn.metrics.markT2LlmFirstToken()
                                fullReply.append(tail.textDelta)
                                sink.onLlmDelta(tail.textDelta, tail.emotion)
                                emit(tail.textDelta)
                            }
                        }

                        SentenceStreamSplitter.splitFlow(cleanTokenFlow).collect { sentence ->
                            sentenceChannel.send(sentence)
                        }
                    } finally {
                        sentenceChannel.close()
                    }
                }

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
                        ttsProvider.synthesizeSentencesFlow(
                            sentences = sentenceChannel,
                            voice = ttsVoice,
                            format = "pcm",
                            sampleRate = sampleRate,
                            onSentenceDispatched = { sentence -> sink.onTtsSentenceStart(sentence) },
                        ).collect { pcmChunk ->
                            val frames = opusEncoder?.encodePcmChunk(pcmChunk)
                                ?: pcmSlicer!!.slice(pcmChunk)
                            for (frame in frames) {
                                audioChannel.send(frame)
                            }
                        }
                        opusEncoder?.flush()?.let { tail -> audioChannel.send(tail) }
                        pcmSlicer?.flush()?.let { tail -> audioChannel.send(tail) }
                    } finally {
                        audioChannel.close()
                    }
                }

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
            if (ttsStarted || !suppressEmptyStop) {
                sink.onTtsStop(finalText)
            }
            if (resetToIdleOnFinish && (ttsStarted || !suppressEmptyStop)) {
                sessionContext.transitionTo(DeviceSessionState.Idle)
            }
            return finalText
        } catch (ex: CancellationException) {
            log.debug("Three-coroutine pipeline cancelled for turn={}", turn.turnId)
            throw ex
        }
    }

    private suspend fun speakFallbackError(
        sessionContext: SessionContext,
        turn: SessionContext.TurnHandle,
        sink: VoiceCallSink,
    ) {
        try {
            executeThreeCoroutinePipeline(
                sessionContext = sessionContext,
                turn = turn,
                ttsVoice = resolveVoiceName(sessionContext),
                tokenFlow = flowOf("[sad]$ERROR_FALLBACK_SPEECH"),
                sink = sink,
            )
        } catch (_: Exception) {
            sink.onError(ERROR_FALLBACK_SPEECH)
            sink.onTtsStop("", "error")
            sessionContext.transitionTo(DeviceSessionState.Idle)
        }
    }

    private fun resolveVoiceName(sessionContext: SessionContext): String =
        sessionContext.voiceOverride?.takeIf { it.isNotBlank() } ?: properties.ai.tts.defaultVoice

    private suspend fun resolveVoiceContext(
        sessionContext: SessionContext,
        userText: String,
    ): VoiceTurnContext = withContext(Dispatchers.IO) {
        val sessionKey = sessionContext.chatSessionKey
        val macAddress = sessionContext.macAddress

        var sessionId: Long? = null
        var history: List<LlmMessage> = emptyList()
        var model = properties.ai.llm.defaultModel
        var systemPrompt = sessionContext.systemPromptOverride?.takeIf { it.isNotBlank() } ?: VOICE_SYSTEM_PROMPT
        var ttsVoice = resolveVoiceName(sessionContext)

        if ((!sessionKey.isNullOrBlank() || !macAddress.isNullOrBlank()) && System.nanoTime() >= dbBackoffUntilNanos.get()) {
            try {
                val device = macAddress?.takeIf { it.isNotBlank() }?.let {
                    deviceMapper.selectByMacAddress(it.trim().uppercase())
                }
                var session = sessionKey?.takeIf { it.isNotBlank() }?.let { sessionMapper.selectBySessionKey(it) }

                // 若设备已注册在 MySQL 且端侧未传 session_key，自动续接或创建默认持久化会话
                if (session == null && device?.id != null) {
                    val deviceId = requireNotNull(device.id)
                    session = sessionMapper.selectPageByDeviceId(deviceId, 0L, 1).firstOrNull()
                        ?: run {
                            val now = Instant.now()
                            val created = ChatSessionEntity(
                                sessionKey = UUID.randomUUID().toString().replace("-", ""),
                                deviceId = deviceId,
                                agentId = device.agentId,
                                title = "默认语音会话",
                                createdAt = now,
                                updatedAt = now,
                            )
                            sessionMapper.insert(created)
                            created
                        }
                    sessionContext.chatSessionKey = session.sessionKey
                }

                val agentId = session?.agentId ?: device?.agentId
                val agent = agentId?.let { agentMapper.selectById(it) }

                if (agent != null) {
                    model = agent.llmModel
                    if (sessionContext.systemPromptOverride.isNullOrBlank()) {
                        systemPrompt = agent.systemPrompt
                    }
                    if (sessionContext.voiceOverride.isNullOrBlank()) {
                        ttsVoice = agent.ttsVoice
                    }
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
                dbBackoffUntilNanos.set(System.nanoTime() + DB_BACKOFF_NANOS)
                log.warn("Database unavailable during voice turn; using in-memory conversation window for 30s: {}", ex.message)
                sessionId = null
            }
        }

        if (history.isEmpty()) {
            history = memoryStore.getRecent(sessionContext.memoryKey(), properties.ai.maxContextMessages)
        }

        // 合并服务端内置 MCP 工具与 ESP32 端侧动态发现的硬件工具（同名以端侧硬件为准）
        val mergedTools = LinkedHashMap<String, com.xiaozhi.service.ai.llm.LlmToolDefinition>()
        mcpToolExecutor.availableTools().forEach { mergedTools[it.name] = it }
        sessionContext.discoveredDeviceTools.forEach { mergedTools[it.name] = it }

        VoiceTurnContext(
            sessionId = sessionId,
            ttsVoice = ttsVoice,
            llmRequest = LlmChatRequest(
                model = model,
                systemPrompt = systemPrompt,
                history = history,
                userInput = userText,
                temperature = properties.ai.llm.temperature,
                tools = mergedTools.values.toList(),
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
