package com.xiaozhi.service.ai.asr

import com.fasterxml.jackson.databind.ObjectMapper
import com.xiaozhi.common.config.XiaozhiProperties
import com.xiaozhi.common.exception.BusinessException
import kotlinx.coroutines.test.runTest
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import java.net.http.HttpClient
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ExecutionException

class DashScopeParaformerAsrProviderTest {

    private val objectMapper = ObjectMapper()
    private val provider = DashScopeParaformerAsrProvider(
        dashScopeHttpClient = HttpClient.newHttpClient(),
        objectMapper = objectMapper,
        properties = XiaozhiProperties(),
        stubAsrProvider = StubAsrProvider(),
    )

    @Test
    fun `falls back to stub when DASHSCOPE_API_KEY is blank`() = runTest {
        val text = provider.transcribe(byteArrayOf(1, 2, 3, 4), "pcm", 16000, "zh")
        assertTrue(text.contains("模拟语音识别"))
    }

    @Test
    fun `parses DashScope task-started, result-generated, heartbeat, auto sentence_end, and task-finished events`() {
        val started = CompletableFuture<Unit>()
        val finished = CompletableFuture<String>()
        val finals = mutableListOf<String>()
        var partial = ""
        var autoEndedSentence: String? = null

        provider.handleEvent(
            rawJson = """{"header":{"event":"task-started","task_id":"t1"}}""",
            startedFuture = started,
            finishedFuture = finished,
            finalSentences = finals,
            onPartial = { partial = it },
        )
        assertTrue(started.isDone)

        provider.handleEvent(
            rawJson = """{"header":{"event":"result-generated"},"payload":{"output":{"sentence":{"text":"","heartbeat":true}}}}""",
            startedFuture = started,
            finishedFuture = finished,
            finalSentences = finals,
            onPartial = { partial = it },
        )

        provider.handleEvent(
            rawJson = """{"header":{"event":"result-generated"},"payload":{"output":{"sentence":{"text":"今天天气","sentence_end":false}}}}""",
            startedFuture = started,
            finishedFuture = finished,
            finalSentences = finals,
            onPartial = { partial = it },
        )
        assertEquals("今天天气", partial)

        provider.handleEvent(
            rawJson = """{"header":{"event":"result-generated"},"payload":{"output":{"sentence":{"text":"今天天气怎么样？","sentence_end":true}}}}""",
            startedFuture = started,
            finishedFuture = finished,
            finalSentences = finals,
            onPartial = { partial = it },
            onSentenceEnd = { autoEndedSentence = it },
        )
        assertEquals("", partial)
        assertEquals("今天天气怎么样？", autoEndedSentence)

        provider.handleEvent(
            rawJson = """{"header":{"event":"task-finished"}}""",
            startedFuture = started,
            finishedFuture = finished,
            finalSentences = finals,
            onPartial = { partial = it },
        )
        assertEquals("今天天气怎么样？", finished.get())
    }

    @Test
    fun `completes exceptionally on task-failed event`() {
        val started = CompletableFuture<Unit>()
        val finished = CompletableFuture<String>()

        provider.handleEvent(
            rawJson = """{"header":{"event":"task-failed","error_code":"InvalidParameter","error_message":"bad format"}}""",
            startedFuture = started,
            finishedFuture = finished,
            finalSentences = mutableListOf(),
            onPartial = {},
        )

        val ex = assertThrows(ExecutionException::class.java) { finished.get() }
        assertTrue(ex.cause is BusinessException)
    }
}
