package com.quanxiaoha.xiaohashu.gateway.filter;

import cn.dev33.satoken.stp.StpUtil;
import lombok.extern.slf4j.Slf4j;
import org.springframework.cloud.gateway.filter.GatewayFilterChain;
import org.springframework.cloud.gateway.filter.GlobalFilter;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

@Component
@Slf4j
public class AddUserId2HeaderFilter implements GlobalFilter {
    /**
     * 请求头中，用户 ID 的键
     */
    private static final String HEADER_USER_ID = "userId";

    /**
     * @param exchange 
     * @param chain
     * @return
     */
    @Override
    public Mono<Void> filter (ServerWebExchange exchange, GatewayFilterChain chain) {
        log.info("UserId Header filter");
        Long userId = null;
        try {
            log.info("==> 网关获取当前登录用户id");
            userId = StpUtil.getLoginIdAsLong();
            log.info("==> 获取当前登录用户id成功");
        } catch(Exception e) {
            // If not login, release
            log.info("==> 获取当前登录用户id失败");
            return chain.filter(exchange);
        }

        log.info("UserId: {}", userId);
        Long finalUserId = userId;
        ServerWebExchange newExchange = exchange.mutate().
                request(builder -> builder.header(HEADER_USER_ID, String.valueOf(finalUserId)))
                .build();
        return chain.filter(newExchange);
    }
}
