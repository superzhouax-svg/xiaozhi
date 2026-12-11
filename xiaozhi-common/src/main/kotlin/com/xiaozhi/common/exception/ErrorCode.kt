package com.xiaozhi.common.exception

import org.springframework.http.HttpStatus

/**
 * 统一业务错误码定义
 */
enum class ErrorCode(
    val code: Int,
    val httpStatus: HttpStatus,
    val defaultMessage: String,
) {
    SUCCESS(0, HttpStatus.OK, "success"),

    // 通用错误 (10xxx)
    BAD_REQUEST(10001, HttpStatus.BAD_REQUEST, "请求参数不合法"),
    NOT_FOUND(10002, HttpStatus.NOT_FOUND, "资源不存在"),
    CONFLICT(10003, HttpStatus.CONFLICT, "资源已存在或状态冲突"),
    UNAUTHORIZED(10004, HttpStatus.UNAUTHORIZED, "未授权访问"),
    FORBIDDEN(10005, HttpStatus.FORBIDDEN, "无权限访问"),
    INTERNAL_ERROR(10500, HttpStatus.INTERNAL_SERVER_ERROR, "服务器内部错误"),

    // 设备相关 (20xxx)
    DEVICE_NOT_FOUND(20001, HttpStatus.NOT_FOUND, "设备不存在"),
    DEVICE_ALREADY_EXISTS(20002, HttpStatus.CONFLICT, "设备已注册"),
    DEVICE_DISABLED(20003, HttpStatus.FORBIDDEN, "设备已被禁用"),
    INVALID_ACTIVATION_CODE(20004, HttpStatus.BAD_REQUEST, "设备激活码无效或已过期"),

    // 智能体相关 (30xxx)
    AGENT_NOT_FOUND(30001, HttpStatus.NOT_FOUND, "智能体角色不存在"),
    AGENT_NAME_EXISTS(30002, HttpStatus.CONFLICT, "智能体名称已存在"),

    // 对话与语音相关 (40xxx)
    SESSION_NOT_FOUND(40001, HttpStatus.NOT_FOUND, "会话不存在"),
    AI_PROVIDER_ERROR(40500, HttpStatus.BAD_GATEWAY, "AI 服务调用失败"),
}
