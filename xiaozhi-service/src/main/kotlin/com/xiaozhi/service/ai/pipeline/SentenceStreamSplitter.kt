package com.xiaozhi.service.ai.pipeline

import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow
import reactor.core.publisher.Flux

/**
 * 流式断句切分器（支持首句激进切分策略，兼顾 TTFA < 1000ms 与后续句子的自然语调）：
 * - 第一句话：累计满 6 个字符且遇到弱停顿标点（，、,:：）立即切出送入 TTS 抢出首声；遇到强停顿标点也立即切出
 * - 第二句及之后：恢复按强停顿标点（。！？；\n!?;）切分，超长句按弱标点/上限兜底
 */
object SentenceStreamSplitter {

    private val HARD_DELIMITERS = setOf('。', '！', '？', '；', '\n', '!', '?', ';')
    private val SOFT_DELIMITERS = setOf('，', '、', ',', '：', ':')

    private const val FIRST_SENTENCE_SOFT_MIN_LEN = 6
    private const val FIRST_SENTENCE_HARD_MIN_LEN = 2
    private const val FIRST_SENTENCE_FORCE_MAX_LEN = 40

    private const val NEXT_SENTENCE_SOFT_MIN_LEN = 28
    private const val NEXT_SENTENCE_FORCE_MAX_LEN = 80

    fun splitFlow(tokenFlow: Flow<String>): Flow<String> = flow {
        val state = SplitterState()
        tokenFlow.collect { chunk ->
            for (sentence in state.append(chunk)) {
                emit(sentence)
            }
        }
        state.flush()?.let { emit(it) }
    }

    fun split(tokenStream: Flux<String>): Flux<String> = Flux.defer {
        val state = SplitterState()
        val sentences = tokenStream.concatMapIterable { chunk -> state.append(chunk) }
        val tail = Flux.defer {
            val remaining = state.flush()
            if (remaining != null) Flux.just(remaining) else Flux.empty()
        }
        sentences.concatWith(tail)
    }

    private class SplitterState {
        private val buffer = StringBuilder()
        private var isFirstSentence = true

        fun append(chunk: String): List<String> {
            val emitted = mutableListOf<String>()
            for (ch in chunk) {
                buffer.append(ch)
                if (shouldEmit(ch)) {
                    val sentence = buffer.toString().trim()
                    buffer.setLength(0)
                    if (sentence.isNotEmpty()) {
                        emitted.add(sentence)
                        isFirstSentence = false
                    }
                }
            }
            return emitted
        }

        fun flush(): String? {
            val remaining = buffer.toString().trim()
            buffer.setLength(0)
            return remaining.takeIf { it.isNotEmpty() }
        }

        private fun shouldEmit(ch: Char): Boolean {
            val len = buffer.length
            return if (isFirstSentence) {
                when {
                    ch in HARD_DELIMITERS && len >= FIRST_SENTENCE_HARD_MIN_LEN -> true
                    ch in SOFT_DELIMITERS && len >= FIRST_SENTENCE_SOFT_MIN_LEN -> true
                    ch == '.' && len >= 4 && !buffer[len - 2].isDigit() -> true
                    len >= FIRST_SENTENCE_FORCE_MAX_LEN -> true
                    else -> false
                }
            } else {
                when {
                    ch in HARD_DELIMITERS -> true
                    ch == '.' && len >= 4 && !buffer[len - 2].isDigit() -> true
                    ch in SOFT_DELIMITERS && len >= NEXT_SENTENCE_SOFT_MIN_LEN -> true
                    len >= NEXT_SENTENCE_FORCE_MAX_LEN -> true
                    else -> false
                }
            }
        }
    }
}
