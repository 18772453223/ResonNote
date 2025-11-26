package com.quanxiaoha.xiaohashu.user.relation.biz.service.impl;

import cn.hutool.core.collection.CollUtil;
import cn.hutool.core.util.RandomUtil;
import com.quanxiaoha.framework.common.response.PageResponse;
import com.quanxiaoha.framework.common.util.JsonUtils;
import com.quanxiaoha.xiaohashu.user.relation.biz.constant.MQConstants;
import com.quanxiaoha.xiaohashu.user.relation.biz.domain.dataobject.FansDO;
import com.quanxiaoha.xiaohashu.user.relation.biz.domain.dataobject.FollowingDO;
import com.quanxiaoha.xiaohashu.user.relation.biz.domain.mapper.FansDOMapper;
import com.quanxiaoha.xiaohashu.user.relation.biz.domain.mapper.FollowingDOMapper;
import com.quanxiaoha.xiaohashu.user.relation.biz.enums.LuaResultEnum;
import com.quanxiaoha.xiaohashu.user.relation.biz.model.dto.FollowUserMqDTO;
import com.quanxiaoha.xiaohashu.user.relation.biz.model.dto.UnfollowUserMqDTO;
import com.quanxiaoha.xiaohashu.user.relation.biz.model.vo.*;
import org.apache.rocketmq.client.producer.SendCallback;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.spring.core.RocketMQTemplate;
import org.springframework.core.io.ClassPathResource;
import com.quanxiaoha.framework.biz.context.holder.LoginUserContextHolder;
import com.quanxiaoha.framework.common.exception.BizException;
import com.quanxiaoha.framework.common.response.Response;
import com.quanxiaoha.framework.common.util.DateUtils;
import com.quanxiaoha.xiaohashu.user.dto.resp.FindUserByIdRspDTO;
import com.quanxiaoha.xiaohashu.user.relation.biz.constant.RedisKeyConstants;
import com.quanxiaoha.xiaohashu.user.relation.biz.enums.ResponseCodeEnum;
import com.quanxiaoha.xiaohashu.user.relation.biz.rpc.UserRpcService;
import com.quanxiaoha.xiaohashu.user.relation.biz.service.RelationService;
import jakarta.annotation.Resource;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.core.ZSetOperations;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.messaging.Message;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;
import org.springframework.scripting.support.ResourceScriptSource;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.util.*;

@Service
@Slf4j
public class RelationServiceImpl implements RelationService {
    @Resource
    private RedisTemplate<String, Object> redisTemplate;

    @Resource
    private UserRpcService userRpcService;

    @Resource
    private FollowingDOMapper followingDOMapper;

    @Resource
    private RocketMQTemplate rocketMQTemplate;

    @Resource(name = "taskExecutor")
    private ThreadPoolTaskExecutor threadPoolTaskExecutor;

    @Resource
    private FansDOMapper fansDOMapper;

    @Override
    public Response<?> follow (FollowUserReqVO followUserReqVO) {
        // 查看关注用户是否为本人
        Long curUserId = LoginUserContextHolder.getUserId();
        Long followUserId = followUserReqVO.getFollowUserId();
        if (Objects.equals(curUserId, followUserId)) {
            throw new BizException(ResponseCodeEnum.CANT_FOLLOW_YOUR_SELF);
        }

        // 查看关注用户是否存在
        FindUserByIdRspDTO findUserByIdRspDTO = userRpcService.findUserById(followUserReqVO.getFollowUserId());
        if (Objects.isNull(findUserByIdRspDTO)) {
            throw new BizException(ResponseCodeEnum.FOLLOW_USER_NOT_EXISTED);
        }

        // 构建当前用户关注列表的 Redis Key
        String followingRedisKey = RedisKeyConstants.buildUserFollowingKey(curUserId);

        DefaultRedisScript<Long> script = new DefaultRedisScript<>();
        // Lua 脚本路径
        script.setScriptSource(new ResourceScriptSource(new ClassPathResource("/lua/follow_check_and_add.lua")));
        // 返回值类型
        script.setResultType(Long.class);

        // 当前时间
        LocalDateTime now = LocalDateTime.now();
        // 当前时间转时间戳
        long timestamp = DateUtils.localDateTime2Timestamp(now);

        // 执行 Lua 脚本，拿到返回结果
        Long result = redisTemplate.execute(script, Collections.singletonList(followingRedisKey), followUserId, timestamp);

        checkLuaScriptResult(result);

        if (Objects.equals(result, LuaResultEnum.ZSET_NOT_EXIST.getCode())) {
            List<FollowingDO> followingDOList = followingDOMapper.selectByUserId(curUserId);
            Long result1;
            // 数据库不存在直接初始化ZSET并add
            if (CollUtil.isEmpty(followingDOList)) {
                DefaultRedisScript<Long> script1 = new DefaultRedisScript<>();
                script1.setScriptSource(new ResourceScriptSource(new ClassPathResource("/lua/follow_add_and_expire.lua")));
                script1.setResultType(Long.class);
                Long timestamp1 = DateUtils.localDateTime2Timestamp(LocalDateTime.now());
                long expireSeconds = 60*60*24 + RandomUtil.randomInt(60*60*24);

                result1 = redisTemplate.execute(script1, Collections.singletonList(followingRedisKey), followUserId, timestamp1, expireSeconds);
            } else {
                // 批量载入ZSET
                DefaultRedisScript<Long> script2 = new DefaultRedisScript<>();
                script2.setScriptSource(new ResourceScriptSource(new ClassPathResource("/lua/follow_batch_add_and_expire.lua")));
                Object[] args = buildFollowZsetLuaArgs(followingDOList);
                script2.setResultType(Long.class);
                result1 = redisTemplate.execute(script2, Collections.singletonList(followingRedisKey), args);
            }

            checkLuaScriptResult(result1);
        }

        // 构建消息体 DTO
        FollowUserMqDTO followUserMqDTO = FollowUserMqDTO.builder()
                .userId(curUserId)
                .followUserId(followUserId)
                .createTime(now)
                .build();

        // 构建消息对象，并将 DTO 转成 Json 字符串设置到消息体中
        Message<String> message = MessageBuilder.withPayload(JsonUtils.toJsonString(followUserMqDTO))
                .build();

        // 通过冒号连接, 可让 MQ 发送给主题 Topic 时，携带上标签 Tag
        String destination = MQConstants.TOPIC_FOLLOW_OR_UNFOLLOW + ":" + MQConstants.TAG_FOLLOW;

        log.info("==> 开始发送关注操作 MQ, 消息体: {}", followUserMqDTO);

        // 这里使用userid构建，确保消息发送到同一个队列，不用followUserId，防止队列容量过高
        String hashKey = String.valueOf(curUserId);
        // 异步发送 MQ 消息，提升接口响应速度
        rocketMQTemplate.asyncSendOrderly(destination, message, hashKey, new SendCallback() {
            @Override
            public void onSuccess(SendResult sendResult) {
                log.info("==> MQ 发送成功，SendResult: {}", sendResult);
            }

            @Override
            public void onException(Throwable throwable) {
                log.error("==> MQ 发送异常: ", throwable);
            }
        });
        return Response.success();
    }

    @Override
    public Response<?> unfollow (UnfollowUserReqVO unfollowUserReqVO) {
        Long unfollowUserId = unfollowUserReqVO.getUnfollowUserId();
        Long curUserId = LoginUserContextHolder.getUserId();

        if (Objects.equals(curUserId, unfollowUserId)) {
            throw new BizException(ResponseCodeEnum.CANT_UNFOLLOW_YOUR_SELF);
        }

        String followUserKey = RedisKeyConstants.buildUserFollowingKey(curUserId);
        // 查redis，有key，如果用户存在，则remove，否则返回用户不存在
        DefaultRedisScript<Long> script = new DefaultRedisScript<>();
        script.setScriptSource(new ResourceScriptSource(new ClassPathResource("/lua/unfollow_check_and_remove")));
        script.setResultType(Long.class);

        Long result = redisTemplate.execute(script, Collections.singletonList(followUserKey), unfollowUserId);
        checkLuaScriptResult(result);

        // 不存在key，从mysql载入，并add
        if (Objects.equals(result, LuaResultEnum.ZSET_NOT_EXIST.getCode())) {
            List<FollowingDO> followingDOList = followingDOMapper.selectByUserId(curUserId);
            if (CollUtil.isEmpty(followingDOList)) {
                throw new BizException(ResponseCodeEnum.NOT_FOLLOWED);
            } else {
                DefaultRedisScript<Long> script1 = new DefaultRedisScript<>();
                script1.setScriptSource(new ResourceScriptSource(new ClassPathResource("lua/follow_batch_add_and_expire.lua")));
                script1.setResultType(Long.class);
                redisTemplate.execute(script1, Collections.singletonList(followUserKey), buildFollowZsetLuaArgs(followingDOList));

                long result1 = redisTemplate.execute(script, Collections.singletonList(followUserKey), unfollowUserId);
                checkLuaScriptResult(result1);
            }
        }

        UnfollowUserMqDTO unfollowUserMqDTO = UnfollowUserMqDTO.builder()
                .userId(curUserId)
                .unfollowUserId(unfollowUserId)
                .createTime(LocalDateTime.now())
                .build();

        String destination = MQConstants.TOPIC_FOLLOW_OR_UNFOLLOW + ":" + MQConstants.TAG_UNFOLLOW;
        Message<String> message = MessageBuilder.withPayload(JsonUtils.toJsonString(unfollowUserMqDTO)).build();

        String hashKey = String.valueOf(curUserId);
        rocketMQTemplate.asyncSendOrderly(destination, message, hashKey, new SendCallback() {

            @Override
            public void onSuccess (SendResult sendResult) {
                log.info("==> MQ 推送成功，SendResult: {}", sendResult);
            }

            @Override
            public void onException (Throwable throwable) {
                log.info("==> MQ 推送异常: ", throwable);
            }
        });

        return Response.success();
    }

    @Override
    public PageResponse<FindFollowingUserRspVO> findFollowUser (FindFollowingListReqVO findFollowingListReqVO) {
        Long userId = findFollowingListReqVO.getUserId();
        Integer pageNo = findFollowingListReqVO.getPageNo();

        // 从redis中查询
        String followingRedisKey = RedisKeyConstants.buildUserFollowingKey(userId);
        Long totalCount = redisTemplate.opsForZSet().zCard(followingRedisKey);

        List<FindFollowingUserRspVO> findFollowingUserRspVOList = new ArrayList<>();
        int limit = 10;

        if (totalCount > 0) {
            long totalPage = PageResponse.getTotalPage(totalCount, limit);
            if (pageNo > totalPage) {
                return PageResponse.success(null, pageNo, totalCount);
            }
            long offset = PageResponse.getOffset(pageNo, limit);
            Set<Object> followingUserIds = redisTemplate.opsForZSet().reverseRangeByScore(followingRedisKey, Double.NEGATIVE_INFINITY, Double.POSITIVE_INFINITY, offset, limit);

            if (CollUtil.isNotEmpty(followingUserIds)) {
                List<Long> userIds = followingUserIds.stream().map(object -> Long.valueOf(object.toString())).toList();
                findFollowingUserRspVOList = rpcUserServiceAndDTO2VO(userIds, findFollowingUserRspVOList);
            }
        } else {
            // 先查询记录总量
            long count = followingDOMapper.selectCountByUserId(userId);

            // 计算一共多少页
            long totalPage = PageResponse.getTotalPage(count, limit);

            // 请求的页码超出了总页数
            if (pageNo > totalPage) return PageResponse.success(null, pageNo, count);

            // 偏移量
            long offset = PageResponse.getOffset(pageNo, limit);

            // 分页查询
            List<FollowingDO> followingDOS = followingDOMapper.selectPageListByUserId(userId, offset, limit);
            // 赋值真实的记录总数
            totalCount = count;

            // 若记录不为空
            if (CollUtil.isNotEmpty(followingDOS)) {
                // 提取所有关注用户 ID 到集合中
                List<Long> userIds = followingDOS.stream().map(FollowingDO::getFollowingUserId).toList();

                // RPC: 调用用户服务，并将 DTO 转换为 VO
                findFollowingUserRspVOList = rpcUserServiceAndDTO2VO(userIds, findFollowingUserRspVOList);

                threadPoolTaskExecutor.submit(() -> syncFollowingList2Redis(userId));
            }
        }
        return PageResponse.success(findFollowingUserRspVOList, pageNo, totalCount);
    }

    @Override
    public PageResponse<FindFansUserRspVO> findFansList(FindFansListReqVO findFansListReqVO) {
        // 想要查询的用户 ID
        Long userId = findFansListReqVO.getUserId();
        // 页码
        Integer pageNo = findFansListReqVO.getPageNo();

        // 先从 Redis 中查询
        String fansListRedisKey = RedisKeyConstants.buildUserFansKey(userId);

        // 查询目标用户粉丝列表 ZSet 的总大小
        long total = redisTemplate.opsForZSet().zCard(fansListRedisKey);

        // 返参
        List<FindFansUserRspVO> findFansUserRspVOS = null;

        // 每页展示 10 条数据
        long limit = 10;

        if (total > 0) { // 缓存中有数据
            // 计算一共多少页
            long totalPage = PageResponse.getTotalPage(total, limit);

            // 请求的页码超出了总页数
            if (pageNo > totalPage) {
                return PageResponse.success(null, pageNo, total);
            }

            // 准备从 Redis 中查询 ZSet 分页数据
            // 每页 10 个元素，计算偏移量
            long offset = PageResponse.getOffset(pageNo, limit);

            // 使用 ZREVRANGEBYSCORE 命令按 score 降序获取元素，同时使用 LIMIT 子句实现分页
            Set<Object> followingUserIdsSet = redisTemplate.opsForZSet()
                    .reverseRangeByScore(fansListRedisKey, Double.NEGATIVE_INFINITY, Double.POSITIVE_INFINITY, offset, limit);

            if (CollUtil.isNotEmpty(followingUserIdsSet)) {
                // 提取所有用户 ID 到集合中
                List<Long> userIds = followingUserIdsSet.stream().map(object -> Long.valueOf(object.toString())).toList();

                // RPC: 批量查询用户信息
                findFansUserRspVOS = rpcUserServiceAndCountServiceAndDTO2VO(userIds);
            }
        } else { // 若 Redis 缓存中无数据，则查询数据库
            // 先查询记录总量
            total = fansDOMapper.selectCountByUserId(userId);

            // 计算一共多少页
            long totalPage = PageResponse.getTotalPage(total, limit);

            // 请求的页码超出了总页数（只允许查询前 500 页）
            if (pageNo > 500 || pageNo > totalPage) return PageResponse.success(null, pageNo, total);

            // 偏移量
            long offset = PageResponse.getOffset(pageNo, limit);

            // 分页查询
            List<FansDO> fansDOS = fansDOMapper.selectPageListByUserId(userId, offset, limit);

            // 若记录不为空
            if (CollUtil.isNotEmpty(fansDOS)) {
                // 提取所有粉丝用户 ID 到集合中
                List<Long> userIds = fansDOS.stream().map(FansDO::getFansUserId).toList();

                // RPC: 调用用户服务、计数服务，并将 DTO 转换为 VO
                findFansUserRspVOS = rpcUserServiceAndCountServiceAndDTO2VO(userIds);

                // 异步将粉丝列表同步到 Redis（最多5000条）
                threadPoolTaskExecutor.submit(() -> syncFansList2Redis(userId));
            }
        }

        return PageResponse.success(findFansUserRspVOS, pageNo, total);
    }


    private void syncFansList2Redis(Long userId) {
        // 查询粉丝列表（最多5000位用户）
        List<FansDO> fansDOS = fansDOMapper.select5000FansByUserId(userId);
        if (CollUtil.isNotEmpty(fansDOS)) {
            // 用户粉丝列表 Redis Key
            String fansListRedisKey = RedisKeyConstants.buildUserFansKey(userId);
            // 构建 Lua 参数
            Object[] luaArgs = buildFansZSetLuaArgs(fansDOS);

            // 执行 Lua 脚本，批量同步关注关系数据到 Redis 中
            DefaultRedisScript<Long> script = new DefaultRedisScript<>();
            script.setScriptSource(new ResourceScriptSource(new ClassPathResource("/lua/follow_batch_add_and_expire.lua")));
            script.setResultType(Long.class);
            redisTemplate.execute(script, Collections.singletonList(fansListRedisKey), luaArgs);
        }
    }
    private List<FindFansUserRspVO> rpcUserServiceAndCountServiceAndDTO2VO(List<Long> userIds) {
        // RPC: 批量查询用户信息
        List<FindUserByIdRspDTO> findUserByIdRspDTOS = userRpcService.findByIds(userIds);
        List<FindFansUserRspVO> findFansUserRspVOS = null;
        // TODO RPC: 批量查询用户的计数数据（笔记总数、粉丝总数）

        // 若不为空，DTO 转 VO
        if (CollUtil.isNotEmpty(findUserByIdRspDTOS)) {
            findFansUserRspVOS = findUserByIdRspDTOS.stream()
                    .map(dto -> FindFansUserRspVO.builder()
                            .userId(dto.getId())
                            .avatar(dto.getAvatar())
                            .nickname(dto.getNickName())
                            .noteTotal(0L) // TODO: 这块的数据暂无，后续补充
                            .fansTotal(0L) // TODO: 这块的数据暂无，后续补充
                            .build())
                    .toList();
        }
        return findFansUserRspVOS;
    }

    private void syncFollowingList2Redis(Long userId) {
        // 查询全量关注用户列表（1000位用户）
        List<FollowingDO> followingDOS = followingDOMapper.selectAllByUserId(userId);
        if (CollUtil.isNotEmpty(followingDOS)) {
            // 用户关注列表 Redis Key
            String followingListRedisKey = RedisKeyConstants.buildUserFollowingKey(userId);
            // 构建 Lua 参数
            Object[] luaArgs = buildFollowZsetLuaArgs(followingDOS);

            // 执行 Lua 脚本，批量同步关注关系数据到 Redis 中
            DefaultRedisScript<Long> script = new DefaultRedisScript<>();
            script.setScriptSource(new ResourceScriptSource(new ClassPathResource("/lua/follow_batch_add_and_expire.lua")));
            script.setResultType(Long.class);
            redisTemplate.execute(script, Collections.singletonList(followingListRedisKey), luaArgs);
        }
    }

    // 检测Lua脚本结果
    private static void checkLuaScriptResult (Long result) {
        LuaResultEnum luaResultEnum = LuaResultEnum.valueOf(result);
        switch (luaResultEnum) {
            case FOLLOW_LIMIT -> throw new BizException(ResponseCodeEnum.FOLLOWING_COUNT_LIMIT);
            case ALREADY_FOLLOWED -> throw new BizException(ResponseCodeEnum.ALREADY_FOLLOWED);
            case NOT_FOLLOWED -> throw new BizException(ResponseCodeEnum.NOT_FOLLOWED);
        }
    }

    // 构造lua参数
    private static Object[] buildFollowZsetLuaArgs (List<FollowingDO> followingDOList) {
        int size = followingDOList.size() * 2 + 1;
        Object[] args = new Object[size];

        int i = 0;
        for (FollowingDO followingDO : followingDOList) {
            args[i+1] = followingDO.getFollowingUserId();
            args[i] = DateUtils.localDateTime2Timestamp(followingDO.getCreateTime());
            i += 2;
        }

        long expireSeconds = 60*60*24 + RandomUtil.randomInt(60*60*24);
        args[size-1] = expireSeconds;

        return args;
    }

    private static Object[] buildFansZSetLuaArgs (List<FansDO> fansDOList) {
        int size = fansDOList.size() * 2 + 1;
        Object[] args = new Object[size];

        int i = 0;
        for (FansDO fansDO : fansDOList) {
            args[i+1] = fansDO.getFansUserId();
            args[i] = DateUtils.localDateTime2Timestamp(fansDO.getCreateTime());
            i += 2;
        }

        long expireSeconds = 60*60*24 + RandomUtil.randomInt(60*60*24);
        args[size-1] = expireSeconds;

        return args;
    }

    private List<FindFollowingUserRspVO> rpcUserServiceAndDTO2VO(List<Long> userIds, List<FindFollowingUserRspVO> findFollowingUserRspVOS) {
        // RPC: 批量查询用户信息
        List<FindUserByIdRspDTO> findUserByIdRspDTOS = userRpcService.findByIds(userIds);

        // 若不为空，DTO 转 VO
        if (CollUtil.isNotEmpty(findUserByIdRspDTOS)) {
            findFollowingUserRspVOS = findUserByIdRspDTOS.stream()
                    .map(dto -> FindFollowingUserRspVO.builder()
                            .userId(dto.getId())
                            .avatar(dto.getAvatar())
                            .nickname(dto.getNickName())
                            .introduction(dto.getIntroduction())
                            .build())
                    .toList();
        }
        return findFollowingUserRspVOS;
    }

    /**
     * 尝试获取分布式锁
     * @param key
     * @return
     */
    private boolean tryLock(String key) {
        Boolean success = redisTemplate.opsForValue().setIfAbsent(key, "1", 5, java.util.concurrent.TimeUnit.SECONDS);
        return Boolean.TRUE.equals(success);
    }

    /**
     * 释放分布式锁
     * @param key
     */
    private void releaseLock(String key) {
        redisTemplate.delete(key);
    }
}

