package com.quanxiaoha.xiaohashu.comment.biz.consumer;

import cn.hutool.core.collection.CollUtil;
import cn.hutool.core.util.RandomUtil;
import com.github.phantomthief.collection.BufferTrigger;
import com.google.common.collect.Lists;
import com.quanxiaoha.framework.common.util.JsonUtils;
import com.quanxiaoha.xiaohashu.comment.biz.constant.MQConstants;
import com.quanxiaoha.xiaohashu.comment.biz.constant.RedisKeyConstants;
import com.quanxiaoha.xiaohashu.comment.biz.domain.dataobject.CommentDO;
import com.quanxiaoha.xiaohashu.comment.biz.domain.mapper.CommentDOMapper;
import com.quanxiaoha.xiaohashu.comment.biz.enums.CommentLevelEnum;
import com.quanxiaoha.xiaohashu.comment.biz.model.dto.CountPublishCommentMqDTO;
import jakarta.annotation.Resource;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.spring.annotation.RocketMQMessageListener;
import org.apache.rocketmq.spring.core.RocketMQListener;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

/*
  * 该消费者重点处理一级评论的 first_reply_comment_id 更新，对于小红书的一级评论，一般会显示该评论一条最早的子评论，设计思路如下
  * 1. 该消费者进行批量处理CommentBOList，首先需要从该list中获取二级评论的parent_id（不直接获取一级评论id是因为这样可以忽略掉没有子评论的一级评论）
  * 2. 批量从redis中判断这些一级评论是否已有了冗余二级评论
  * 3. redis中有则无需管，没有的则获取这些ids，然后从数据库中读取他们对应的first_reply_comment_id，对于数据库中有的，说明只是缓存失效，异步批量更新Redis
  * 4. 数据库没有的，需要从数据库中查询最早的一级评论的子评论，然后异步批量更新Redis
 */
@Component
@RocketMQMessageListener(consumerGroup = "xiaohashu_group_first_reply_comment_id" + MQConstants.TOPIC_COUNT_NOTE_COMMENT, // Group 组
        topic = MQConstants.TOPIC_COUNT_NOTE_COMMENT // 主题 Topic
)
@Slf4j
public class OneLevelCommentFirstReplyCommentIdUpdateConsumer implements RocketMQListener<String> {

    @Resource
    private RedisTemplate<String, Object> redisTemplate;

    @Resource
    private CommentDOMapper commentDOMapper;

    @Resource(name = "taskExecutor")
    private ThreadPoolTaskExecutor threadPoolTaskExecutor;

    private BufferTrigger<String> bufferTrigger = BufferTrigger.<String>batchBlocking()
            .bufferSize(50000) // 缓存队列的最大容量
            .batchSize(1000)   // 一批次最多聚合 1000 条
            .linger(Duration.ofSeconds(1)) // 多久聚合一次（1s 一次）
            .setConsumerEx(this::consumeMessage) // 设置消费者方法
            .build();

    @Override
    public void onMessage(String body) {
        bufferTrigger.enqueue(body);
    }

    private void consumeMessage(List<String> bodys) {
        log.info("==> 【一级评论 first_reply_comment_id 更新】聚合消息, size: {}", bodys.size());
        log.info("==> 【一级评论 first_reply_comment_id 更新】聚合消息, {}", JsonUtils.toJsonString(bodys));

        List<CountPublishCommentMqDTO> publishCommentMqDTOS = Lists.newArrayList();
        bodys.forEach(body -> {
            try {
                List<CountPublishCommentMqDTO> list = JsonUtils.parseList(body, CountPublishCommentMqDTO.class);
                publishCommentMqDTOS.addAll(list);
            } catch (Exception e) {
                log.error("", e);
            }
        });

        // 过滤获取二级评论的parentid，获取需要更新的一级评论id
        List<Long> parentIds = publishCommentMqDTOS.stream()
                .filter(publishCommentMqDTO -> Objects.equals(publishCommentMqDTO.getLevel(), CommentLevelEnum.TWO.getCode()))
                .map(CountPublishCommentMqDTO::getParentId)
                .distinct() // 去重
                .toList();

        if (CollUtil.isEmpty(parentIds)) return;

        // 批量从redis中判断一级评论是否已有冗余二级评论
        List<String> keys = parentIds.stream()
                .map(RedisKeyConstants::buildHaveFirstReplyCommentKey)
                .toList();

        List<Object> values = redisTemplate.opsForValue().multiGet(keys);
        // 获取redis中没有的 ids
        List<Long> missingIds = new ArrayList<>();
        for (int i = 0; i < parentIds.size(); i++) {
            if (Objects.isNull(values.get(i))) {
                missingIds.add(parentIds.get(i));
            }
        }

        if (CollUtil.isNotEmpty(missingIds)) {
            List<CommentDO> commentDOList = commentDOMapper.selectByCommentIds(missingIds);
            threadPoolTaskExecutor.submit(() -> {
                List<Long> needSyncCommentIds = commentDOList.stream()
                        .filter(commentDO -> commentDO.getFirstReplyCommentId() != 0)
                        .map(CommentDO::getId)
                        .toList();

                // 获取需要同步的评论id
                sync2Redis(needSyncCommentIds);
            });

            // 获取需要更新的评论id
            List<Long> needUpdateCommentIds = commentDOList.stream()
                    .filter(commentDO -> commentDO.getFirstReplyCommentId() == 0)
                    .map(CommentDO::getId)
                    .toList();

            if (CollUtil.isNotEmpty(needUpdateCommentIds)) {
                needUpdateCommentIds.forEach(needUpdateCommentId -> {
                    CommentDO commentDO = commentDOMapper.selectEarliestByParentId(needUpdateCommentId);
                    // 更新
                    if (Objects.nonNull(commentDO)) {
                        commentDOMapper.updateFirstReplyCommentIdByPrimaryKey(needUpdateCommentId, commentDO.getId());
                    }
                });
                threadPoolTaskExecutor.submit(() -> sync2Redis(needUpdateCommentIds));
            }
        }
    }

    // 批量同步到Redis
    private void sync2Redis(List<Long> needSyncCommentIds) {
        // 获取 ValueOperations
        ValueOperations<String, Object> valueOperations = redisTemplate.opsForValue();

        // 使用 RedisTemplate 的管道模式，允许在一个操作中批量发送多个命令，防止频繁操作 Redis
        redisTemplate.executePipelined((RedisCallback<?>) (connection) -> {
            needSyncCommentIds.forEach(needSyncCommentId -> {
                // 构建 Redis Key
                String key = RedisKeyConstants.buildHaveFirstReplyCommentKey(needSyncCommentId);

                // 批量设置值并指定过期时间（5小时以内）
                valueOperations.set(key, 1, RandomUtil.randomInt(5 * 60 * 60), TimeUnit.SECONDS);
            });
            return null;
        });
    }
}

