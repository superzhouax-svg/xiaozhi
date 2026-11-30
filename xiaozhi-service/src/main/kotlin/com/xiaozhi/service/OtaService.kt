package com.xiaozhi.service

import com.xiaozhi.service.model.dto.OtaCheckRequest
import com.xiaozhi.service.model.vo.OtaCheckVO

interface OtaService {
    fun checkUpdate(request: OtaCheckRequest): OtaCheckVO
}
