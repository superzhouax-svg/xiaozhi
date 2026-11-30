package com.xiaozhi.common.response

import com.xiaozhi.common.exception.ErrorCode
import java.time.Instant

/**
 * 统一 API 响应结构
 */
data class ApiResponse<T>(
    val code: Int,
    val message: String,
    val data: T? = null,
    val timestamp: Long = Instant.now().toEpochMilli(),
) {
    companion object {
        fun <T> ok(data: T? = null, message: String = "success"): ApiResponse<T> =
            ApiResponse(code = ErrorCode.SUCCESS.code, message = message, data = data)

        fun fail(errorCode: ErrorCode, message: String? = null): ApiResponse<Nothing> =
            ApiResponse(code = errorCode.code, message = message ?: errorCode.defaultMessage)

        fun fail(code: Int, message: String): ApiResponse<Nothing> =
            ApiResponse(code = code, message = message)
    }
}
