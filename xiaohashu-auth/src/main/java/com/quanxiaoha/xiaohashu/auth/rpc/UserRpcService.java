package com.quanxiaoha.xiaohashu.auth.rpc;

import com.quanxiaoha.framework.common.response.Response;
import com.quanxiaoha.xiaohashu.user.api.UserFeignApi;
import com.quanxiaoha.xiaohashu.user.dto.req.FindUserByPhoneReqDTO;
import com.quanxiaoha.xiaohashu.user.dto.req.RegisterUserReqDTO;
import com.quanxiaoha.xiaohashu.user.dto.req.UpdatePasswordReqDTO;
import com.quanxiaoha.xiaohashu.user.dto.resp.FindUserByPhoneRspDTO;
import jakarta.annotation.Resource;
import org.springframework.stereotype.Component;

@Component
public class UserRpcService {
    @Resource
    private UserFeignApi userFeignApi;

    public Long registerUser (String phone) {
        RegisterUserReqDTO registerUserReqDTO = new RegisterUserReqDTO(phone);
        Response<Long> response = userFeignApi.registerUser(registerUserReqDTO);

        if (response.isSuccess()) {
            return response.getData();
        }
        return null;
    }

    public FindUserByPhoneRspDTO findUserByPhone (String phone) {
        FindUserByPhoneReqDTO reqDTO = new FindUserByPhoneReqDTO(phone);
        Response<FindUserByPhoneRspDTO> response = userFeignApi.findUserByPhone(reqDTO);

        if (response.isSuccess()) {
            return response.getData();
        }
        return null;
    }

    public void updateUserPassword (String encodePassword) {
        UpdatePasswordReqDTO reqDTO = new UpdatePasswordReqDTO(encodePassword);
        userFeignApi.updatePassword(reqDTO);
    }
}