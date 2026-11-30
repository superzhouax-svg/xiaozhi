package com.xiaozhi.web.config

import com.xiaozhi.common.exception.BusinessException
import com.xiaozhi.common.exception.ErrorCode
import com.xiaozhi.common.response.ApiResponse
import jakarta.validation.ConstraintViolationException
import org.slf4j.LoggerFactory
import org.springframework.http.ResponseEntity
import org.springframework.http.converter.HttpMessageNotReadableException
import org.springframework.web.bind.MethodArgumentNotValidException
import org.springframework.web.bind.annotation.ExceptionHandler
import org.springframework.web.bind.annotation.RestControllerAdvice
import org.springframework.web.servlet.resource.NoResourceFoundException

/**
 * 全局异常处理器：统一收敛异常响应并避免泄露敏感内部信息
 */
@RestControllerAdvice
class GlobalExceptionHandler {

    private val log = LoggerFactory.getLogger(javaClass)

    @ExceptionHandler(BusinessException::class)
    fun handleBusinessException(ex: BusinessException): ResponseEntity<ApiResponse<Nothing>> {
        log.warn("Business exception: code={}, message={}", ex.errorCode.code, ex.message)
        return ResponseEntity
            .status(ex.errorCode.httpStatus)
            .body(ApiResponse.fail(ex.errorCode, ex.message))
    }

    @ExceptionHandler(MethodArgumentNotValidException::class)
    fun handleValidationException(ex: MethodArgumentNotValidException): ResponseEntity<ApiResponse<Nothing>> {
        val details = ex.bindingResult.fieldErrors.joinToString("; ") { "${it.field}: ${it.defaultMessage}" }
        val message = details.ifBlank { ErrorCode.BAD_REQUEST.defaultMessage }
        log.warn("Validation failed: {}", message)
        return ResponseEntity
            .status(ErrorCode.BAD_REQUEST.httpStatus)
            .body(ApiResponse.fail(ErrorCode.BAD_REQUEST, message))
    }

    @ExceptionHandler(ConstraintViolationException::class)
    fun handleConstraintViolation(ex: ConstraintViolationException): ResponseEntity<ApiResponse<Nothing>> {
        val details = ex.constraintViolations.joinToString("; ") { "${it.propertyPath}: ${it.message}" }
        val message = details.ifBlank { ErrorCode.BAD_REQUEST.defaultMessage }
        log.warn("Constraint violation: {}", message)
        return ResponseEntity
            .status(ErrorCode.BAD_REQUEST.httpStatus)
            .body(ApiResponse.fail(ErrorCode.BAD_REQUEST, message))
    }

    @ExceptionHandler(HttpMessageNotReadableException::class)
    fun handleUnreadableMessage(ex: HttpMessageNotReadableException): ResponseEntity<ApiResponse<Nothing>> {
        log.warn("Malformed request body: {}", ex.mostSpecificCause.message)
        return ResponseEntity
            .status(ErrorCode.BAD_REQUEST.httpStatus)
            .body(ApiResponse.fail(ErrorCode.BAD_REQUEST, "请求体格式错误"))
    }

    @ExceptionHandler(NoResourceFoundException::class)
    fun handleNoResourceFound(ex: NoResourceFoundException): ResponseEntity<ApiResponse<Nothing>> {
        return ResponseEntity
            .status(ErrorCode.NOT_FOUND.httpStatus)
            .body(ApiResponse.fail(ErrorCode.NOT_FOUND, "请求路径不存在"))
    }

    @ExceptionHandler(Exception::class)
    fun handleUnexpectedException(ex: Exception): ResponseEntity<ApiResponse<Nothing>> {
        log.error("Unhandled exception occurred", ex)
        return ResponseEntity
            .status(ErrorCode.INTERNAL_ERROR.httpStatus)
            .body(ApiResponse.fail(ErrorCode.INTERNAL_ERROR))
    }
}
