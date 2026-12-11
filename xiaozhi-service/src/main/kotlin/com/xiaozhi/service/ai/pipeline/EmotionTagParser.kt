package com.xiaozhi.service.ai.pipeline

/**
 * 流式情绪标签解析器：
 * 引导大模型在回复句首输出 `[happy]`、`[thinking]`、`[surprised]` 等短标签，
 * 流式剥离该标签避免 TTS 误读，同时将情绪标识透传给 ESP32 屏幕表情 / 模拟器 UI。
 */
class EmotionTagParser {

    companion object {
        private val SUPPORTED_EMOTIONS = setOf(
            "neutral", "happy", "laughing", "funny", "sad", "angry",
            "crying", "loving", "embarrassed", "surprised", "shocked",
            "thinking", "winking", "cool", "relaxed", "sleepy", "confident",
        )
        private const val MAX_PREFIX_BUFFER = 20
    }

    data class ParseResult(
        val emotion: String? = null,
        val textDelta: String = "",
    )

    private var decided = false
    private val prefixBuffer = StringBuilder()

    fun feed(chunk: String): ParseResult {
        if (chunk.isEmpty()) return ParseResult()
        if (decided) return ParseResult(textDelta = chunk)

        prefixBuffer.append(chunk)
        val current = prefixBuffer.toString()
        val trimmedStart = current.trimStart()

        if (trimmedStart.isEmpty()) {
            return ParseResult()
        }

        if (!trimmedStart.startsWith("[")) {
            decided = true
            prefixBuffer.setLength(0)
            return ParseResult(textDelta = current)
        }

        val closeIdx = trimmedStart.indexOf(']')
        if (closeIdx > 0) {
            val tag = trimmedStart.substring(1, closeIdx).trim().lowercase()
            val rest = trimmedStart.substring(closeIdx + 1).trimStart()
            decided = true
            prefixBuffer.setLength(0)
            return if (tag in SUPPORTED_EMOTIONS) {
                ParseResult(emotion = tag, textDelta = rest)
            } else {
                ParseResult(textDelta = current)
            }
        }

        if (trimmedStart.length > MAX_PREFIX_BUFFER) {
            decided = true
            prefixBuffer.setLength(0)
            return ParseResult(textDelta = current)
        }

        return ParseResult()
    }

    fun flush(): ParseResult {
        if (decided || prefixBuffer.isEmpty()) return ParseResult()
        decided = true
        val remaining = prefixBuffer.toString()
        prefixBuffer.setLength(0)
        return ParseResult(textDelta = remaining)
    }
}
