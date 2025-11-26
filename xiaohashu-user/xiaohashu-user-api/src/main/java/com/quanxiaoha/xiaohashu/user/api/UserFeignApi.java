package com.quanxiaoha.xiaohashu.user.api;

import com.quanxiaoha.framework.common.response.Response;
import com.quanxiaoha.xiaohashu.user.constant.ApiConstants;
import com.quanxiaoha.xiaohashu.user.dto.req.*;
import com.quanxiaoha.xiaohashu.user.dto.resp.FindUserByIdRspDTO;
import com.quanxiaoha.xiaohashu.user.dto.resp.FindUserByPhoneRspDTO;
import org.springframework.cloud.openfeign.FeignClient;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;

import java.util.List;

@FeignClient(name = ApiConstants.SERVICE_NAME)
public interface UserFeignApi {
    String prefix = "/user";
    /**
     * 注册用户
     *
     * @param registerUserReqDTO
     * @return
     */
    @PostMapping(prefix + "/register")
    Response<Long> registerUser(@RequestBody RegisterUserReqDTO registerUserReqDTO);

    /**
     * 获取用户信息
     *
     * @param reqDTO
     * @return
     */
    @PostMapping(prefix + "/findByPhone")
    Response<FindUserByPhoneRspDTO> findUserByPhone(@RequestBody FindUserByPhoneReqDTO reqDTO);

    /**
     * 更新用户密码
     *
     * @param reqDTO
     * @return
     */
    @PostMapping(prefix + "/password/update")
    Response<?> updatePassword(@RequestBody UpdatePasswordReqDTO reqDTO);

    /**
     * 使用ID获取用户信息
     *
     * @param reqDTO
     * @return
     */
    @PostMapping(prefix + "/findById")
    Response<FindUserByIdRspDTO> findUserById(@RequestBody FindUserByIdReqDTO reqDTO);

    /**
     * 使用ID批量获取用户信息
     *
     * @param reqDTO
     * @return
     */
    @PostMapping(prefix + "/findByIds")
    Response<List<FindUserByIdRspDTO>> findByIds(@RequestBody FindUsersByIdsReqDTO reqDTO);

}
