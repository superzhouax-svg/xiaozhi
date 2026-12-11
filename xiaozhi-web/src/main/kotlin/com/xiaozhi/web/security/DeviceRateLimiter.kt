package com.xiaozhi.web.security

import com.xiaozhi.common.config.XiaozhiProperties
import org.springframework.stereotype.Component
import java.util.ArrayDeque
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger

/**
 * 按设备粒度的并发连接数控制与滑动窗口对话频控，防止异常固件死循环刷爆百炼额度
 */
@Component
class DeviceRateLimiter(
    private val properties: XiaozhiProperties,
) {
    private val activeConnections = ConcurrentHashMap<String, AtomicInteger>()
    private val turnTimestamps = ConcurrentHashMap<String, ArrayDeque<Long>>()

    fun tryAcquireSession(deviceKey: String): Boolean {
        val maxConn = properties.security.maxConcurrentSessionsPerDevice
        if (maxConn <= 0) return true

        val counter = activeConnections.computeIfAbsent(deviceKey) { AtomicInteger(0) }
        while (true) {
            val current = counter.get()
            if (current >= maxConn) return false
            if (counter.compareAndSet(current, current + 1)) return true
        }
    }

    fun releaseSession(deviceKey: String) {
        val counter = activeConnections[deviceKey] ?: return
        val remaining = counter.decrementAndGet()
        if (remaining <= 0) {
            activeConnections.remove(deviceKey, counter)
        }
    }

    fun tryConsumeTurn(deviceKey: String, nowMillis: Long = System.currentTimeMillis()): Boolean {
        val maxPerMin = properties.security.maxTurnsPerMinutePerDevice
        if (maxPerMin <= 0) return true

        val window = turnTimestamps.computeIfAbsent(deviceKey) { ArrayDeque() }
        synchronized(window) {
            val cutoff = nowMillis - 60_000L
            while (window.isNotEmpty() && window.peekFirst() < cutoff) {
                window.removeFirst()
            }
            if (window.size >= maxPerMin) return false
            window.addLast(nowMillis)
            return true
        }
    }
}
