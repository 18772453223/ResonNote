package com.quanxiaoha.xiaohashu.user.biz.service;

import com.quanxiaoha.framework.common.response.Response;
import com.quanxiaoha.xiaohashu.user.biz.model.vo.UpdateUserInfoReqVO;
import com.quanxiaoha.xiaohashu.user.dto.req.*;
import com.quanxiaoha.xiaohashu.user.dto.resp.FindUserByIdRspDTO;
import com.quanxiaoha.xiaohashu.user.dto.resp.FindUserByPhoneRspDTO;

import java.util.List;

public interface UserService {
    /**
     * 更新用户信息
     *
     * @param reqVO
     * @return
     */
    Response<?> updateUserInfo(UpdateUserInfoReqVO reqVO);

    /**
     * 用户注册
     *
     * @param registerUserReqDTO
     * @return
     */
    Response<Long> registerUser(RegisterUserReqDTO registerUserReqDTO);

    /**
     * 手机号码查询用户
     *
     *
     */
    Response<FindUserByPhoneRspDTO> findUserByPhone(FindUserByPhoneReqDTO reqDTO);

    /**
     * 修改密码
     *
     */
    Response<?> updatePassword(UpdatePasswordReqDTO reqDTO);

    /**
     * 根据id获取用户信息
     */
    Response<FindUserByIdRspDTO> findUserById(FindUserByIdReqDTO reqDTO);

    /**
     * 批量根据用户 ID 查询用户信息
     *
     * @param findUsersByIdsReqDTO
     * @return
     */
    Response<List<FindUserByIdRspDTO>> findByIds(FindUsersByIdsReqDTO findUsersByIdsReqDTO);
}
