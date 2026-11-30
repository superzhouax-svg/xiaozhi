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
    fun `parses DashScope task-started, result-generated, heartbeat, and task-finished events`() {
        val started = CompletableFuture<Unit>()
        val finished = CompletableFuture<String>()
        val finals = mutableListOf<String>()
        var partial = ""

        provider.handleEvent(
            """{"header":{"event":"task-started","task_id":"t1"}}""",
            started,
            finished,
            finals,
        ) { partial = it }
        assertTrue(started.isDone)

        provider.handleEvent(
            """{"header":{"event":"result-generated"},"payload":{"output":{"sentence":{"text":"","heartbeat":true}}}}""",
            started,
            finished,
            finals,
        ) { partial = it }

        provider.handleEvent(
            """{"header":{"event":"result-generated"},"payload":{"output":{"sentence":{"text":"今天天气","sentence_end":false}}}}""",
            started,
            finished,
            finals,
        ) { partial = it }
        assertEquals("今天天气", partial)

        provider.handleEvent(
            """{"header":{"event":"result-generated"},"payload":{"output":{"sentence":{"text":"今天天气怎么样？","sentence_end":true}}}}""",
            started,
            finished,
            finals,
        ) { partial = it }
        assertEquals("", partial)

        provider.handleEvent(
            """{"header":{"event":"task-finished"}}""",
            started,
            finished,
            finals,
        ) { partial = it }
        assertEquals("今天天气怎么样？", finished.get())
    }

    @Test
    fun `completes exceptionally on task-failed event`() {
        val started = CompletableFuture<Unit>()
        val finished = CompletableFuture<String>()

        provider.handleEvent(
            """{"header":{"event":"task-failed","error_code":"InvalidParameter","error_message":"bad format"}}""",
            started,
            finished,
            mutableListOf(),
        ) {}

        val ex = assertThrows(ExecutionException::class.java) { finished.get() }
        assertTrue(ex.cause is BusinessException)
    }
}
