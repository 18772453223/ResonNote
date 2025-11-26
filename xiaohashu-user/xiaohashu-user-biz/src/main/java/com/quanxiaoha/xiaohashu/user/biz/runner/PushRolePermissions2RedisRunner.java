package com.quanxiaoha.xiaohashu.user.biz.runner;

import cn.hutool.core.collection.CollUtil;
import com.google.common.collect.Lists;
import com.quanxiaoha.framework.common.util.JsonUtils;
import com.quanxiaoha.xiaohashu.user.biz.constant.RedisKeyConstants;
import com.quanxiaoha.xiaohashu.user.biz.domain.dataobject.PermissionDO;
import com.quanxiaoha.xiaohashu.user.biz.domain.dataobject.RoleDO;
import com.quanxiaoha.xiaohashu.user.biz.domain.dataobject.RolePermissionDO;
import com.quanxiaoha.xiaohashu.user.biz.domain.mapper.PermissionDOMapper;
import com.quanxiaoha.xiaohashu.user.biz.domain.mapper.RoleDOMapper;
import com.quanxiaoha.xiaohashu.user.biz.domain.mapper.RolePermissionDOMapper;
import jakarta.annotation.Resource;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.stereotype.Component;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

@Component
@Slf4j
public class PushRolePermissions2RedisRunner implements ApplicationRunner {
    @Resource
    private RoleDOMapper roleDOMapper;

    @Resource
    private RolePermissionDOMapper rolePermissionDOMapper;

    @Resource
    private PermissionDOMapper permissionDOMapper;

    @Resource
    private RedisTemplate<String, Object> redisTemplate;

    // 权限同步标记 Key
    private static final String PUSH_PERMISSION_FLAG = "push.permission.flag";

    /**
     * @param args
     * @throws Exception
     */
    @Override
    public void run (ApplicationArguments args){
        // 是否能够同步数据: 原子操作，只有在键 PUSH_PERMISSION_FLAG 不存在时，才会设置该键的值为 "1"，并设置过期时间为 1 天
        boolean canPushed = redisTemplate.opsForValue().setIfAbsent(PUSH_PERMISSION_FLAG, "1", 1, TimeUnit.DAYS);

        // 如果无法同步权限数据
        if (!canPushed) {
            log.warn("==> 角色权限数据已经同步至 Redis 中，不再同步...");
            return;
        }

        log.info("==>Start to push role permission into redis");

        try {
            // Obtain all enabled roles
            List<RoleDO> roleDOs = roleDOMapper.selectEnabledList();

            if (CollUtil.isNotEmpty(roleDOs)) {
                List<Long> roleIds = roleDOs.stream().map(RoleDO::getId).toList();

                // Obtain role permisson-id with roleId
                List<RolePermissionDO> rolePermissionDOs = rolePermissionDOMapper.selectByRoleIds(roleIds);
                Map<Long, List<Long>> rolePermissionIdsMap = rolePermissionDOs.stream()
                        .collect(Collectors.groupingBy(RolePermissionDO::getRoleId, Collectors.mapping(RolePermissionDO::getPermissionId, Collectors.toList())));

                // Select permissions available on App
                List<PermissionDO> permissionDOs = permissionDOMapper.selectAppEnabledList();
                Map<Long, PermissionDO> permissionDOMap = permissionDOs.stream()
                        .collect(Collectors.toMap(PermissionDO::getId, permissionDO -> permissionDO));

                // Map the roleId and permissionDO
                Map<String, List<String>> rolePermissionDOMap = new HashMap<>();

                // Go through all roleIds and distribute the permissions
                roleDOs.forEach(roleDO -> {
                    Long roleId = roleDO.getId();

                    String roleKey = roleDO.getRoleKey();
                    List<Long> permissionIds = rolePermissionIdsMap.get(roleId);
                    List<String> permissionKeys = Lists.newArrayList();
                    if (CollUtil.isNotEmpty(permissionIds)) {
                        permissionIds.forEach(permissionId -> {
                            String permissionKey = permissionDOMap.get(permissionId).getPermissionKey();

                            if (StringUtils.isNotBlank(permissionKey)) {
                                permissionKeys.add(permissionKey);
                            }
                        });

                        rolePermissionDOMap.put(roleKey, permissionKeys);
                    }
                });
                rolePermissionDOMap.forEach((roleKey, perKey) -> {
                    String key = RedisKeyConstants.buildRolePermissionsKey(roleKey);
                    redisTemplate.opsForValue().set(key, JsonUtils.toJsonString(perKey));
                });
            }

            log.info("==>Finish to push role permission into redis");
        } catch (Exception e) {
            log.error("==>Push role permission into redis failed", e);
        }
    }
}
