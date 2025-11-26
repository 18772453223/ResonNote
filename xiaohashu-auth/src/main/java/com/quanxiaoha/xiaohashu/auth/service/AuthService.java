package com.quanxiaoha.xiaohashu.auth.service;

import com.quanxiaoha.framework.common.response.Response;
import com.quanxiaoha.xiaohashu.auth.vo.user.UpdatePasswordReqVO;
import com.quanxiaoha.xiaohashu.auth.vo.user.UserLoginReqVO;

public interface AuthService {
    /**
     * 登录与注册
     * @param userLoginReqVO
     * @return
     */
    Response<String> loginAndRegister(UserLoginReqVO userLoginReqVO);

    /**
     * 登出
     * @return
     */
    Response<?> logout ();

    /**
     * 修改密码
     * @param updatePasswordReqVO
     * @return
     */
    Response<?> updatePassword (UpdatePasswordReqVO updatePasswordReqVO);
}
