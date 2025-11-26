package com.quanxiaoha.xiaohashu.auth.service;

import com.quanxiaoha.framework.common.response.Response;
import com.quanxiaoha.xiaohashu.auth.vo.verificationcode.SendVerificationCodeReqVO;

public interface VerificationCodeService {
    /**
     * 发送验证码
     *
     * @param sendVerificationCodeReqVO 手机号
     * @return 验证码
     */
    Response<?> send(SendVerificationCodeReqVO sendVerificationCodeReqVO);
}
