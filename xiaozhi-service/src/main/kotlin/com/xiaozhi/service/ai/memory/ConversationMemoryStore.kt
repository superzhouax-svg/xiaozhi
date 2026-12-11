package com.xiaozhi.service.ai.memory

import com.xiaozhi.service.ai.llm.LlmMessage
import org.springframework.stereotype.Component
import java.util.ArrayDeque
import java.util.concurrent.ConcurrentHashMap

/**
 * 内存短期多轮对话记忆滑动窗口：
 * 即使未绑定数据库 sessionKey 或 MySQL 尚未就绪，单台设备/模拟器也能在语音通话中保持多轮上下文记忆。
 */
@Component
class ConversationMemoryStore {

    private val windows = ConcurrentHashMap<String, ArrayDeque<LlmMessage>>()

    fun getRecent(memoryKey: String, maxMessages: Int): List<LlmMessage> {
        if (memoryKey.isBlank() || maxMessages <= 0) return emptyList()
        val deque = windows[memoryKey] ?: return emptyList()
        synchronized(deque) {
            if (deque.size <= maxMessages) return deque.toList()
            return deque.toList().takeLast(maxMessages)
        }
    }

    fun appendTurn(memoryKey: String, userText: String, assistantText: String, maxMessages: Int) {
        if (memoryKey.isBlank() || maxMessages <= 0) return
        val deque = windows.computeIfAbsent(memoryKey) { ArrayDeque() }
        synchronized(deque) {
            if (userText.isNotBlank()) {
                deque.addLast(LlmMessage(role = "user", content = userText.trim()))
            }
            if (assistantText.isNotBlank()) {
                deque.addLast(LlmMessage(role = "assistant", content = assistantText.trim()))
            }
            while (deque.size > maxMessages) {
                deque.removeFirst()
            }
        }
    }

    fun clear(memoryKey: String) {
        windows.remove(memoryKey)
    }
}
