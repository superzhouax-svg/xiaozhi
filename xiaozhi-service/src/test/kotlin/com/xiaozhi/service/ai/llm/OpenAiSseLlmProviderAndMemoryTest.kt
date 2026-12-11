package com.xiaozhi.service.ai.llm

import com.fasterxml.jackson.databind.ObjectMapper
import com.xiaozhi.common.config.XiaozhiProperties
import com.xiaozhi.service.ai.memory.ConversationMemoryStore
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test
import org.springframework.web.reactive.function.client.WebClient

class OpenAiSseLlmProviderAndMemoryTest {

    private val provider = OpenAiSseLlmProvider(
        llmWebClient = WebClient.builder().build(),
        objectMapper = ObjectMapper(),
        properties = XiaozhiProperties(),
    )

    @Test
    fun `accumulates streamed OpenAI SSE tool_calls deltas across chunks`() {
        val acc = linkedMapOf<Int, OpenAiSseLlmProvider.ToolCallAccumulator>()
        provider.parseSseChunk(
            """{"choices":[{"delta":{"tool_calls":[{"index":0,"id":"call_1","function":{"name":"calculate","arguments":"{\"a\":12,"}}]}}]}""",
            acc,
        )
        provider.parseSseChunk(
            """{"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":"\"b\":3,\"operator\":\"+\"}"}}]}}]}""",
            acc,
        )

        assertEquals("call_1", acc[0]?.id)
        assertEquals("calculate", acc[0]?.name.toString())
        assertEquals("""{"a":12,"b":3,"operator":"+"}""", acc[0]?.arguments.toString())
    }

    @Test
    fun `ConversationMemoryStore keeps bounded sliding window per device`() {
        val store = ConversationMemoryStore()
        store.appendTurn("AA:BB", "第一句", "回复1", maxMessages = 4)
        store.appendTurn("AA:BB", "第二句", "回复2", maxMessages = 4)
        store.appendTurn("AA:BB", "第三句", "回复3", maxMessages = 4)

        val recent = store.getRecent("AA:BB", 4)
        assertEquals(4, recent.size)
        assertEquals("第二句", recent[0].content)
        assertEquals("回复3", recent[3].content)
    }
}
