package com.quanxiaoha.xiaohashu.auth.service.impl;

import cn.dev33.satoken.stp.SaTokenInfo;
import cn.dev33.satoken.stp.StpUtil;
import com.google.common.base.Preconditions;
import com.quanxiaoha.framework.biz.context.holder.LoginUserContextHolder;
import com.quanxiaoha.framework.common.exception.BizException;
import com.quanxiaoha.framework.common.response.Response;
import com.quanxiaoha.xiaohashu.auth.constant.RedisKeyConstants;
import com.quanxiaoha.xiaohashu.auth.enums.LoginTypeEnum;
import com.quanxiaoha.xiaohashu.auth.enums.ResponseCodeEnum;
import com.quanxiaoha.xiaohashu.auth.rpc.UserRpcService;
import com.quanxiaoha.xiaohashu.auth.service.AuthService;
import com.quanxiaoha.xiaohashu.auth.vo.user.UpdatePasswordReqVO;
import com.quanxiaoha.xiaohashu.auth.vo.user.UserLoginReqVO;
import com.quanxiaoha.xiaohashu.user.dto.resp.FindUserByPhoneRspDTO;
import jakarta.annotation.Resource;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.stereotype.Service;

import java.util.Objects;

@Service
@Slf4j

public class AuthServiceImpl implements AuthService {
    @Resource
    private RedisTemplate<String, Object> redisTemplate;

    @Resource
    private PasswordEncoder passwordEncoder;

    @Resource
    private UserRpcService userRpcService;

    /**
     * 登录与注册
     *
     * @param userLoginReqVO
     * @return
     */
    @Override
    public Response<String> loginAndRegister (UserLoginReqVO userLoginReqVO) {
        String phone = userLoginReqVO.getPhone();
        String code = userLoginReqVO.getCode();
        Integer type = userLoginReqVO.getType();

        Long userId = null;
        LoginTypeEnum loginTypeEnum = LoginTypeEnum.valueOf(type);

        // Log in by verification code
        if (loginTypeEnum == LoginTypeEnum.VERIFICATION_CODE) {
            // Test if code is valid
            /*if (StringUtils.isBlank(code)) {
                return Response.fail(ResponseCodeEnum.PARAM_NOT_VALID.getErrorCode(), "验证码不能为空");
            }*/

            // Use Guava Preconditions to simplify the validation
            Preconditions.checkArgument(!StringUtils.isBlank(code), "验证码不能为空");

            String key = RedisKeyConstants.buildVerificationCodeKey(phone);
            String validCode = (String)redisTemplate.opsForValue().get(key);

            if (!StringUtils.equals(validCode, code)) {
                throw new BizException(ResponseCodeEnum.VERIFICATION_CODE_ERROR);
            }

            userId = userRpcService.registerUser(phone);
            if (Objects.isNull(userId)){
                throw new BizException(ResponseCodeEnum.LOGIN_FAIL);
            }
        } else if(loginTypeEnum == LoginTypeEnum.PASSWORD){

            FindUserByPhoneRspDTO rspDTO = userRpcService.findUserByPhone(phone);
            if (Objects.isNull(rspDTO)) {
                throw new BizException(ResponseCodeEnum.USER_NOT_FOUND);
            }

            if (!passwordEncoder.matches(userLoginReqVO.getPassword(), rspDTO.getPassword())) {
                throw new BizException(ResponseCodeEnum.PHONE_OR_PASSWORD_ERROR);
            }
            userId = rspDTO.getId();
        } else {
            throw new BizException(ResponseCodeEnum.SYSTEM_ERROR);
        }

        StpUtil.login(userId);
        SaTokenInfo tokenInfo = StpUtil.getTokenInfo();

        return Response.success(tokenInfo.tokenValue);
    }

    @Override
    public Response<?> logout () {
        Long userId = LoginUserContextHolder.getUserId();

        StpUtil.logout(userId);
        return Response.success();
    }

    /**
     * 修改密码
     *
     * @param updatePasswordReqVO
     * @return
     */
    @Override
    public Response<?> updatePassword (UpdatePasswordReqVO updatePasswordReqVO) {
        String newPassword = updatePasswordReqVO.getNewPassword();
        String encodedPassword = passwordEncoder.encode(newPassword);

        userRpcService.updateUserPassword(encodedPassword);

        return Response.success();
    }
}
