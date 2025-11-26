package com.quanxiaoha.xiaohashu.user.dto.req;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@AllArgsConstructor
@NoArgsConstructor
@Builder

public class UpdatePasswordReqDTO {
    /**
     * 密码
     */
    private String encodePassword;
}
