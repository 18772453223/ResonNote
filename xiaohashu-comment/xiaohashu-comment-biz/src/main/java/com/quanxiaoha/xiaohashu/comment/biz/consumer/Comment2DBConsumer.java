package com.quanxiaoha.xiaohashu.comment.biz.consumer;

import cn.hutool.core.collection.CollUtil;
import com.google.common.collect.Lists;
import com.google.common.util.concurrent.RateLimiter;
import com.quanxiaoha.framework.common.util.JsonUtils;
import com.quanxiaoha.framework.common.util.RedisLuaScriptUtils;
import com.quanxiaoha.xiaohashu.comment.biz.constant.MQConstants;
import com.quanxiaoha.xiaohashu.comment.biz.constant.RedisKeyConstants;
import com.quanxiaoha.xiaohashu.comment.biz.domain.dataobject.CommentDO;
import com.quanxiaoha.xiaohashu.comment.biz.domain.mapper.CommentDOMapper;
import com.quanxiaoha.xiaohashu.comment.biz.enums.CommentLevelEnum;
import com.quanxiaoha.xiaohashu.comment.biz.model.bo.CommentBO;
import com.quanxiaoha.xiaohashu.comment.biz.model.dto.CountPublishCommentMqDTO;
import com.quanxiaoha.xiaohashu.comment.biz.model.dto.PublishCommentMqDTO;
import com.quanxiaoha.xiaohashu.comment.biz.rpc.KeyValueRpcService;
import jakarta.annotation.PreDestroy;
import jakarta.annotation.Resource;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.apache.rocketmq.client.consumer.DefaultMQPushConsumer;
import org.apache.rocketmq.client.consumer.listener.ConsumeConcurrentlyStatus;
import org.apache.rocketmq.client.consumer.listener.MessageListenerConcurrently;
import org.apache.rocketmq.client.exception.MQClientException;
import org.apache.rocketmq.client.producer.SendCallback;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.common.consumer.ConsumeFromWhere;
import org.apache.rocketmq.common.protocol.heartbeat.MessageModel;
import org.apache.rocketmq.spring.core.RocketMQTemplate;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.messaging.Message;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.scripting.support.ResourceScriptSource;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.*;
import java.util.stream.Collectors;


@Component
@Slf4j
public class Comment2DBConsumer {

    @Resource
    private CommentDOMapper commentDOMapper;

    @Resource
    private TransactionTemplate transactionTemplate;

    @Resource
    private KeyValueRpcService keyValueRpcService;

    @Value("${rocketmq.name-server}")
    private String namesrvAddr;

    @Resource
    private RedisTemplate<String, Object> redisTemplate;

    private DefaultMQPushConsumer consumer;

    // 每秒创建 1000 个令牌
    private RateLimiter rateLimiter = RateLimiter.create(1000);

    @Bean
    public DefaultMQPushConsumer mqPushConsumer(RocketMQTemplate rocketMQTemplate) throws MQClientException {
        // Group 组
        String group = "xiaohashu_group_" + MQConstants.TOPIC_PUBLISH_COMMENT;

        // 创建一个新的 DefaultMQPushConsumer 实例，并指定消费者的消费组名
        consumer = new DefaultMQPushConsumer(group);

        // 设置 RocketMQ 的 NameServer 地址
        consumer.setNamesrvAddr(namesrvAddr);

        // 订阅指定的主题，并设置主题的订阅规则（"*" 表示订阅所有标签的消息）
        consumer.subscribe(MQConstants.TOPIC_PUBLISH_COMMENT, "*");

        // 设置消费者消费消息的起始位置，如果队列中没有消息，则从最新的消息开始消费。
        consumer.setConsumeFromWhere(ConsumeFromWhere.CONSUME_FROM_LAST_OFFSET);

        // 设置消息消费模式，这里使用集群模式 (CLUSTERING)
        consumer.setMessageModel(MessageModel.CLUSTERING);

        // 设置每批次消费的最大消息数量，这里设置为 30，表示每次拉取时最多消费 30 条消息
        consumer.setConsumeMessageBatchMaxSize(30);

        // 注册消息监听器
        consumer.registerMessageListener((MessageListenerConcurrently) (msgs, context) -> {
            log.info("==> 本批次消息大小: {}", msgs.size());
            try {
                // 令牌桶流控
                rateLimiter.acquire();

                // 将对象json批量解析
                List<PublishCommentMqDTO> publishCommentMqDTOList = new ArrayList<>();
                msgs.forEach(msg -> {
                    String body = new String(msg.getBody());
                    publishCommentMqDTOList.add(JsonUtils.parseObject(body, PublishCommentMqDTO.class));
                });

                // 获取不为空的 replyCommentId
                List<Long> replyCommentIdList = publishCommentMqDTOList.stream()
                        .map(PublishCommentMqDTO::getReplyCommentId)
                        .filter(Objects::nonNull)
                        .toList();

                List<CommentDO> commentDOList = null;
                if (CollUtil.isNotEmpty(replyCommentIdList)) {
                    commentDOList = commentDOMapper.selectByCommentIds(replyCommentIdList);
                }

                Map<Long, CommentDO> commentMap = new HashMap<>();
                if (CollUtil.isNotEmpty(commentDOList)) {
                    commentMap = commentDOList.stream()
                            .collect(Collectors.toMap(CommentDO::getId, commentDO -> commentDO));
                }

                List<CommentBO> commentBOList = new ArrayList<>();
                for (PublishCommentMqDTO publishCommentMqDTO : publishCommentMqDTOList) {
                    String imgUrl = publishCommentMqDTO.getImageUrl();
                    CommentBO commentBO = CommentBO.builder()
                            .id(publishCommentMqDTO.getCommentId())
                            .noteId(publishCommentMqDTO.getNoteId())
                            .userId(publishCommentMqDTO.getCreatorId())
                            .imageUrl(StringUtils.isBlank(imgUrl)? "" : imgUrl)
                            .level(CommentLevelEnum.ONE.getCode())
                            .isTop(false)
                            .replyTotal(0l)
                            .likeTotal(0l)
                            .parentId(0l)
                            .createTime(publishCommentMqDTO.getCreateTime())
                            .updateTime(publishCommentMqDTO.getCreateTime())
                            .build();

                    // 检测content内容
                    if (StringUtils.isNotBlank(publishCommentMqDTO.getContent())) {
                        commentBO.setIsContentEmpty(false);
                        commentBO.setContent(publishCommentMqDTO.getContent());
                        commentBO.setContentUuid(UUID.randomUUID().toString());
                    }

                    // 检测是否有回复他人消息情况
                    if (Objects.nonNull(publishCommentMqDTO.getReplyCommentId())) {
                        CommentDO commentDO = commentMap.get(publishCommentMqDTO.getReplyCommentId());
                        if (Objects.nonNull(commentDO)) {
                            // 为二级评论
                            commentBO.setLevel(CommentLevelEnum.TWO.getCode());
                            commentBO.setReplyCommentId(commentDO.getId());
                            commentBO.setReplyUserId(commentDO.getUserId());
                            // 父评论 ID
                            commentBO.setParentId(commentDO.getId());
                            if (Objects.equals(commentDO.getLevel(), CommentLevelEnum.TWO.getCode())) { // 如果回复的评论属于二级评论
                                commentBO.setParentId(commentDO.getParentId());
                            }
                        }
                    }

                    commentBOList.add(commentBO);
                }

                Integer insertedRows = transactionTemplate.execute(status -> {
                    try {
                        Integer count = commentDOMapper.batchInsert(commentBOList);
                        List<CommentBO> contentNotNullCommentBOList = commentBOList.stream()
                                .filter(commentBO -> StringUtils.isNotBlank(commentBO.getContent()))
                                .toList();

                        if (CollUtil.isNotEmpty(contentNotNullCommentBOList)) {
                            keyValueRpcService.batchAddCommentContent(contentNotNullCommentBOList);
                        }
                        return count;
                    } catch(Exception e) {
                        status.setRollbackOnly();
                        log.error("", e);
                        throw e;
                    }
                });

                // 发送评论计数mq
                if (Objects.nonNull(insertedRows) && insertedRows > 0) {
                    List<CountPublishCommentMqDTO> countPublishCommentMqDTOList = commentBOList.stream()
                            .map(commentBO -> CountPublishCommentMqDTO.builder()
                                    .commentId(commentBO.getId())
                                    .noteId(commentBO.getNoteId())
                                    .level(commentBO.getLevel())
                                    .parentId(commentBO.getParentId())
                                    .build())
                            .toList();

                    Message<String> message = MessageBuilder.withPayload(JsonUtils.toJsonString(countPublishCommentMqDTOList))
                            .build();

                    // 评论同步到redis
                    syncOneLevelComment2RedisZSet(commentBOList);

                    rocketMQTemplate.asyncSend(MQConstants.TOPIC_COUNT_NOTE_COMMENT, message, new SendCallback() {

                        @Override
                        public void onSuccess (SendResult sendResult) {
                            log.info("==> 评论计数发送成功");
                        }

                        @Override
                        public void onException (Throwable throwable) {
                            log.info("==> 评论计数发送失败");
                        }
                    });
                }
                // 手动 ACK，告诉 RocketMQ 这批次消息消费成功
                return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
            } catch (Exception e) {
                log.error("", e);
                // 手动 ACK，告诉 RocketMQ 这批次消息处理失败，稍后再进行重试
                return ConsumeConcurrentlyStatus.RECONSUME_LATER;
            }
        });

        // 启动消费者
        consumer.start();
        return consumer;
    }

    private void syncOneLevelComment2RedisZSet(List<CommentBO> commentBOS) {
        // 过滤出一级评论，并按所属笔记进行分组，转换为一个 Map 字典
        Map<Long, List<CommentBO>> commentIdAndBOListMap = commentBOS.stream()
                .filter(commentBO -> Objects.equals(commentBO.getLevel(), CommentLevelEnum.ONE.getCode())) // 仅过滤一级评论
                .collect(Collectors.groupingBy(CommentBO::getNoteId));

        // 循环字典
        commentIdAndBOListMap.forEach((noteId, commentBOList) -> {
            // 构建 Redis 热点评论 ZSET Key
            String key = RedisKeyConstants.buildCommentListKey(noteId);

            // 构建执行 Lua 脚本所需的 ARGS 参数
            List<Object> args = Lists.newArrayList();
            commentBOList.forEach(commentBO -> {
                args.add(commentBO.getId()); // Member: 评论ID
                args.add(0); // Score: 热度值，初始值为 0
            });

            // 执行 Lua 脚本
            RedisLuaScriptUtils.execute(redisTemplate, Long.class, "/lua/add_note_comments.lua", key, args);
        });
    }

    @PreDestroy
    public void destroy() {
        if (Objects.nonNull(consumer)) {
            try {
                consumer.shutdown();  // 关闭消费者
            } catch (Exception e) {
                log.error("", e);
            }
        }
    }

}

