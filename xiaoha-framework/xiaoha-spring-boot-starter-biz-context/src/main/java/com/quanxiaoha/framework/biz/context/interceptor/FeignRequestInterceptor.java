package com.quanxiaoha.framework.biz.context.interceptor;

import com.quanxiaoha.framework.biz.context.holder.LoginUserContextHolder;
import com.quanxiaoha.framework.common.constant.GlobalConstants;
import feign.RequestInterceptor;
import feign.RequestTemplate;
import lombok.extern.slf4j.Slf4j;

import java.util.Objects;

@Slf4j
public class FeignRequestInterceptor implements RequestInterceptor {
    /**
     * @param requestTemplate
     */
    @Override
    public void apply (RequestTemplate requestTemplate) {
        Long userId = LoginUserContextHolder.getUserId();
        if (!Objects.isNull(userId)) {
            log.info("FeignRequestInterceptor## USER_ID:{}", userId);
            requestTemplate.header(GlobalConstants.USER_ID, String.valueOf(userId));
        }
    }
}
