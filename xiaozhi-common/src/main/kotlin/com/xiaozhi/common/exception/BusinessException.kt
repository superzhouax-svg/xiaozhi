package com.xiaozhi.common.exception

/**
 * 统一业务异常
 */
class BusinessException(
    val errorCode: ErrorCode,
    override val message: String = errorCode.defaultMessage,
    cause: Throwable? = null,
) : RuntimeException(message, cause)
