package com.xiaozhi.service.ai.pipeline

import kotlinx.coroutines.flow.flowOf
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.test.runTest
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test
import reactor.core.publisher.Flux

class SentenceStreamSplitterTest {

    @Test
    fun `aggressively splits first sentence on weak punctuation at 6+ chars then uses hard punctuation`() = runTest {
        val tokens = flowOf(
            "今天的天气真不错，",
            "阳光照在窗户上，",
            "特别适合出去散步。",
            "你想去哪里玩？",
        )
        val sentences = SentenceStreamSplitter.splitFlow(tokens).toList()

        // 首句满 6 字遇逗号立刻切出抢首声；第二句遇逗号不切，等到句号才切
        assertEquals(
            listOf(
                "今天的天气真不错，",
                "阳光照在窗户上，特别适合出去散步。",
                "你想去哪里玩？",
            ),
            sentences,
        )
    }

    @Test
    fun `splits streaming Flux tokens and flushes tail cleanly`() {
        val tokens = Flux.just("好的，", "我是小智。", "今天天气", "真不错！", "有什么可以帮你")
        val sentences = SentenceStreamSplitter.split(tokens).collectList().block().orEmpty()

        // “好的，” 只有 3 个字（< 6），不触发弱标点切分，等到句号才切出第一句
        assertEquals(listOf("好的，我是小智。", "今天天气真不错！", "有什么可以帮你"), sentences)
    }
}
