package com.quanxiaoha.xiaohashu.user.relation.biz.consumer;

import com.alibaba.nacos.shaded.com.google.common.util.concurrent.RateLimiter;
import com.quanxiaoha.framework.common.util.DateUtils;
import com.quanxiaoha.framework.common.util.JsonUtils;
import com.quanxiaoha.xiaohashu.user.relation.biz.constant.MQConstants;
import com.quanxiaoha.xiaohashu.user.relation.biz.constant.RedisKeyConstants;
import com.quanxiaoha.xiaohashu.user.relation.biz.domain.dataobject.FansDO;
import com.quanxiaoha.xiaohashu.user.relation.biz.domain.dataobject.FollowingDO;
import com.quanxiaoha.xiaohashu.user.relation.biz.domain.mapper.FansDOMapper;
import com.quanxiaoha.xiaohashu.user.relation.biz.domain.mapper.FollowingDOMapper;
import com.quanxiaoha.xiaohashu.user.relation.biz.enums.FollowUnfollowTypeEnum;
import com.quanxiaoha.xiaohashu.user.relation.biz.model.dto.CountFollowUnfollowMqDTO;
import com.quanxiaoha.xiaohashu.user.relation.biz.model.dto.FollowUserMqDTO;
import com.quanxiaoha.xiaohashu.user.relation.biz.model.dto.UnfollowUserMqDTO;
import jakarta.annotation.Resource;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.apache.rocketmq.client.producer.SendCallback;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.common.message.Message;
import org.apache.rocketmq.spring.annotation.ConsumeMode;
import org.apache.rocketmq.spring.annotation.RocketMQMessageListener;
import org.apache.rocketmq.spring.core.RocketMQListener;

import org.apache.rocketmq.spring.core.RocketMQTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.scripting.support.ResourceScriptSource;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.Collections;
import java.util.Objects;

@Component
@Slf4j
@RocketMQMessageListener(consumerGroup = "xiaohashu_group_" + MQConstants.TOPIC_FOLLOW_OR_UNFOLLOW, // Group 组
        topic = MQConstants.TOPIC_FOLLOW_OR_UNFOLLOW, // 消费的主题 Topic
        consumeMode = ConsumeMode.ORDERLY // 设置为顺序消费模式
)

public class FollowUnfollowConsumer implements RocketMQListener<Message> {
    @Resource
    private TransactionTemplate transactionTemplate;

    @Resource
    private FollowingDOMapper followingDOMapper;

    @Resource
    private FansDOMapper fansDOMapper;

    @Resource
    private RateLimiter rateLimiter;

    @Resource
    private RedisTemplate<String, Object> redisTemplate;

    @Resource
    private RocketMQTemplate rocketMQTemplate;

    @Override
    public void onMessage (Message message) {
        rateLimiter.acquire();
        log.info("==> 收到 MQ 消息: {}", message);
        String jsonVal = new String(message.getBody());
        String tags = message.getTags();

        if (StringUtils.equals(tags, MQConstants.TAG_FOLLOW)) {
            handleFollowTag(jsonVal);
        } else if (StringUtils.equals(tags, MQConstants.TAG_UNFOLLOW)) {
            handleUnfollowTag(jsonVal);
        }
    }

    private void handleFollowTag (String jsonVal) {
        FollowUserMqDTO followUserMqDTO = JsonUtils.parseObject(jsonVal, FollowUserMqDTO.class);
        if (Objects.isNull(followUserMqDTO)) {
            return;
        }

        Boolean isSavedSuccess = Objects.equals(Boolean.TRUE, transactionTemplate.execute(status -> {
            try {
                FollowingDO followingDO = FollowingDO.builder()
                        .userId(followUserMqDTO.getUserId())
                        .followingUserId(followUserMqDTO.getFollowUserId())
                        .createTime(followUserMqDTO.getCreateTime())
                        .build();

                int count = followingDOMapper.insert(followingDO);
                if (count > 0) {
                    fansDOMapper.insert(FansDO.builder()
                            .userId(followUserMqDTO.getFollowUserId())
                            .fansUserId(followUserMqDTO.getUserId())
                            .createTime(followUserMqDTO.getCreateTime())
                            .build());
                }

                return true;
            } catch (Exception e) {
                log.error("==> MQ 消息处理异常: ", e);
                status.setRollbackOnly();
            }

            return false;
        }));

        if (Objects.equals(Boolean.TRUE, isSavedSuccess)) {
            // 更新 fans redis
            DefaultRedisScript<Long> redisScript = new DefaultRedisScript<>();
            redisScript.setScriptSource(new ResourceScriptSource(new ClassPathResource("/lua/follow_check_and_update_fans_zset.lua")));
            redisScript.setResultType(Long.class);
            long timestamp = DateUtils.localDateTime2Timestamp(followUserMqDTO.getCreateTime());
            String fansRedisKey= RedisKeyConstants.buildUserFansKey(followUserMqDTO.getFollowUserId());
            Long userId = followUserMqDTO.getUserId();

            log.info("==> 添加 fans redis: key = {}, value = {}, timestamp = {}", fansRedisKey, userId, timestamp);

            Long result = redisTemplate.execute(redisScript, Collections.singletonList(fansRedisKey), userId, timestamp);
            log.info("=> redis数据添加成功： result = {}", result);

            // 发送 MQ 通知计数服务：统计关注数
            // 构建消息体 DTO
            CountFollowUnfollowMqDTO countFollowUnfollowMqDTO = CountFollowUnfollowMqDTO.builder()
                    .userId(userId)
                    .targetUserId(followUserMqDTO.getUserId())
                    .type(FollowUnfollowTypeEnum.FOLLOW.getCode()) // 关注
                    .build();

            // 发送 MQ
            sendMQ(countFollowUnfollowMqDTO);
        }
    }

    private void handleUnfollowTag (String jsonVal) {
        UnfollowUserMqDTO unfollowUserMqDTO = JsonUtils.parseObject(jsonVal, UnfollowUserMqDTO.class);
        if (Objects.isNull(unfollowUserMqDTO)) {
            return;
        }

        Boolean isDeletedSuccess = Objects.equals(Boolean.TRUE, transactionTemplate.execute(status -> {
            try {
                Long unfollowUserId = unfollowUserMqDTO.getUnfollowUserId();
                Long userId = unfollowUserMqDTO.getUserId();
                int count = followingDOMapper.deleteByUserIdAndUnfollowUserId(userId, unfollowUserId);
                if (count > 0) {
                    fansDOMapper.deleteByUserIdAndFansUserId(unfollowUserId, userId);
                }

                return true;
            } catch (Exception e) {
                log.error("==> 取关数据库操作异常: ", e);
                status.setRollbackOnly();
            }

            return false;
        }));

        if (Objects.equals(Boolean.TRUE, isDeletedSuccess)) {
            String fansRedisKey= RedisKeyConstants.buildUserFansKey(unfollowUserMqDTO.getUnfollowUserId());
            // 删除成功直接remove
            redisTemplate.opsForZSet().remove(fansRedisKey, unfollowUserMqDTO.getUserId());

            // 发送 MQ 通知计数服务：统计关注数
            // 构建消息体 DTO
            CountFollowUnfollowMqDTO countFollowUnfollowMqDTO = CountFollowUnfollowMqDTO.builder()
                    .userId(unfollowUserMqDTO.getUserId())
                    .targetUserId(unfollowUserMqDTO.getUnfollowUserId())
                    .type(FollowUnfollowTypeEnum.UNFOLLOW.getCode()) // 取关
                    .build();

            // 发送 MQ
            sendMQ(countFollowUnfollowMqDTO);
        }
    }

    // 异步发送关注取关计数消息
    private void sendMQ (CountFollowUnfollowMqDTO countFollowUnfollowMqDTO) {
        log.info("==> 发送 MQ 消息: {}", countFollowUnfollowMqDTO);
        org.springframework.messaging.Message<String> message = MessageBuilder.withPayload(JsonUtils.toJsonString(countFollowUnfollowMqDTO))
                .build();

        rocketMQTemplate.asyncSend(MQConstants.TOPIC_COUNT_FOLLOWING, message, new SendCallback() {
            @Override
            public void onSuccess(SendResult sendResult) {
                log.info("==> 【计数服务：关注数】MQ 发送成功，SendResult: {}", sendResult);
            }

            @Override
            public void onException(Throwable throwable) {
                log.error("==> 【计数服务：关注数】MQ 发送异常: ", throwable);
            }
        });

        // 发送 MQ 通知计数服务：统计粉丝数
        rocketMQTemplate.asyncSend(MQConstants.TOPIC_COUNT_FANS, message, new SendCallback() {
            @Override
            public void onSuccess(SendResult sendResult) {
                log.info("==> 【计数服务：粉丝数】MQ 发送成功，SendResult: {}", sendResult);
            }

            @Override
            public void onException(Throwable throwable) {
                log.error("==> 【计数服务：粉丝数】MQ 发送异常: ", throwable);
            }
        });
    }
}
