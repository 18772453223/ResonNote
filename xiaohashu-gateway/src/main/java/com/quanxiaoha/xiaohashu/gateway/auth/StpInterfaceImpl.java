package com.quanxiaoha.xiaohashu.gateway.auth;

import cn.dev33.satoken.stp.StpInterface;
import cn.hutool.core.collection.CollUtil;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.quanxiaoha.xiaohashu.gateway.constant.RedisKeyConstants;
import jakarta.annotation.Resource;
import lombok.SneakyThrows;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;

@Component
@Slf4j
public class StpInterfaceImpl implements StpInterface {
    @Resource
    private RedisTemplate<String, String> redisTemplate;

    @Resource
    private ObjectMapper objectMapper;

    @SneakyThrows
    @Override
    public List<String> getPermissionList(Object loginId, String loginType) {
        // 返回此 loginId 拥有的权限列表
        log.info("## 获取用户权限列表, loginId: {}", loginId);

        String userRoleKey = RedisKeyConstants.buildUserRoleKey(Long.valueOf((String)loginId));
        String userRoleValue = redisTemplate.opsForValue().get(userRoleKey);

        if (StringUtils.isBlank(userRoleValue)) {
            return null;
        }
        List<String> userRoleValueList = objectMapper.readValue(userRoleValue, new TypeReference<>() {});
        List<String> rolePermissionKeys = userRoleValueList.stream()
                .map(RedisKeyConstants::buildRolePermissionsKey)
                .toList();

        List<String> rolePermissionValues = redisTemplate.opsForValue().multiGet(rolePermissionKeys);
        if (CollUtil.isNotEmpty(rolePermissionValues)) {
            List<String> permissions = new ArrayList<>();
            rolePermissionValues.forEach(rolePermissionValue -> {
                List<String> rolePermissionValueList = null;
                try {
                    rolePermissionValueList = objectMapper.readValue(rolePermissionValue, new TypeReference<>() {});
                } catch (JsonProcessingException e) {
                    log.error("==> JSON 解析错误: ", e);
                }
                permissions.addAll(rolePermissionValueList);
            });

            return permissions;
        }
        return null;
    }

    @SneakyThrows
    @Override
    public List<String> getRoleList(Object loginId, String loginType) {
        log.info("## 获取用户角色列表, loginId: {}", loginId);

        // 返回此 loginId 拥有的角色列表
        String userRolesKey = RedisKeyConstants.buildUserRoleKey(Long.valueOf((String)loginId));

        log.info("## 获取用户角色列表, userRolesKey: {}", userRolesKey);

        String userRolesValue = redisTemplate.opsForValue().get(userRolesKey);

        if (StringUtils.isBlank(userRolesValue)) {
            return null;
        }

        return objectMapper.readValue(userRolesValue, new TypeReference<>() {});
    }
}
