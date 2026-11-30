package com.xiaozhi.web.config

import com.xiaozhi.common.config.XiaozhiProperties
import com.xiaozhi.web.websocket.XiaozhiWebSocketHandler
import org.springframework.context.annotation.Configuration
import org.springframework.web.socket.config.annotation.EnableWebSocket
import org.springframework.web.socket.config.annotation.WebSocketConfigurer
import org.springframework.web.socket.config.annotation.WebSocketHandlerRegistry

@Configuration
@EnableWebSocket
class WebSocketConfig(
    private val xiaozhiWebSocketHandler: XiaozhiWebSocketHandler,
    private val properties: XiaozhiProperties,
) : WebSocketConfigurer {

    override fun registerWebSocketHandlers(registry: WebSocketHandlerRegistry) {
        registry.addHandler(xiaozhiWebSocketHandler, properties.websocket.path)
            .setAllowedOriginPatterns(*properties.websocket.allowedOrigins.toTypedArray())
    }
}
