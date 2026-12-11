package com.xiaozhi.service.ai.pipeline

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Test

class EmotionTagParserTest {

    @Test
    fun `extracts chunked emotion tag and strips it from TTS text`() {
        val parser = EmotionTagParser()
        val r1 = parser.feed("[hap")
        assertNull(r1.emotion)
        assertEquals("", r1.textDelta)

        val r2 = parser.feed("py] 你好呀！")
        assertEquals("happy", r2.emotion)
        assertEquals("你好呀！", r2.textDelta)

        val r3 = parser.feed("今天很开心。")
        assertNull(r3.emotion)
        assertEquals("今天很开心。", r3.textDelta)
    }

    @Test
    fun `passes through untagged text immediately without buffering`() {
        val parser = EmotionTagParser()
        val r1 = parser.feed("直接开始说话")
        assertNull(r1.emotion)
        assertEquals("直接开始说话", r1.textDelta)
    }
}
