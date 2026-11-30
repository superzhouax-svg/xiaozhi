package com.xiaozhi.common.response

/**
 * 统一分页响应结构（框架无关，适配 MyBatis 手动/插件分页）
 */
data class PageResponse<T>(
    val items: List<T>,
    val page: Int,
    val size: Int,
    val totalElements: Long,
    val totalPages: Int,
) {
    companion object {
        fun <T> of(items: List<T>, page: Int, size: Int, totalElements: Long): PageResponse<T> {
            val safeSize = size.coerceAtLeast(1)
            val totalPages = if (totalElements == 0L) 0 else ((totalElements + safeSize - 1) / safeSize).toInt()
            return PageResponse(
                items = items,
                page = page.coerceAtLeast(0),
                size = safeSize,
                totalElements = totalElements,
                totalPages = totalPages,
            )
        }
    }
}
