package com.quanxiaoha.xiaohashu.note.biz.rpc;

import com.quanxiaoha.framework.common.response.Response;
import com.quanxiaoha.xiaohashu.user.api.UserFeignApi;
import com.quanxiaoha.xiaohashu.user.dto.req.FindUserByIdReqDTO;
import com.quanxiaoha.xiaohashu.user.dto.resp.FindUserByIdRspDTO;
import jakarta.annotation.Resource;
import org.springframework.stereotype.Component;

import java.util.Objects;

@Component
public class UserRpcService {
    @Resource
    private UserFeignApi userFeignApi;

    /**
     * 查询用户信息
     *
     * @param userId
     * @return
     */
    public FindUserByIdRspDTO findUserById(Long userId) {
        FindUserByIdReqDTO reqDTO = new FindUserByIdReqDTO(userId);
        Response<?> response = userFeignApi.findUserById(reqDTO);
        if (Objects.isNull(response) || !response.isSuccess()) {
            return null;
        }
        return (FindUserByIdRspDTO) response.getData();
    }
}
