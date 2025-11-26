package com.quanxiaoha.framework.biz.context.filter;

import com.quanxiaoha.framework.biz.context.holder.LoginUserContextHolder;
import com.quanxiaoha.framework.common.constant.GlobalConstants;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;

@Slf4j
// OncePerRequest 确保过滤器只被调用一次，并且每次调用都处理完请求。
public class HeaderUserId2ContextFilter extends OncePerRequestFilter {
    /**
     * @param request
     * @param response
     * @param filterChain
     * @throws ServletException
     * @throws IOException
     */
    @Override
    protected void doFilterInternal (HttpServletRequest request, HttpServletResponse response, FilterChain filterChain) throws ServletException, IOException {
        String userId = request.getHeader(GlobalConstants.USER_ID);
        log.info("HeaderUserId2ContextFilter## USER_ID:{}", userId);


        if (StringUtils.isNotBlank(userId)) {
            LoginUserContextHolder.setUserId(Long.valueOf(userId));
        }

        try {
            filterChain.doFilter(request, response);
        } catch(Exception e) {
            LoginUserContextHolder.remove();
            log.info("Remove login thread local");
        }

    }
}
