package com.quanxiaoha.xiaohashu.note.biz.consumer;

import cn.hutool.core.collection.CollUtil;
import com.alibaba.nacos.shaded.io.grpc.internal.JsonUtil;
import com.google.common.util.concurrent.RateLimiter;
import com.quanxiaoha.framework.common.util.JsonUtils;
import com.quanxiaoha.xiaohashu.note.biz.constant.MQConstants;
import com.quanxiaoha.xiaohashu.note.biz.domain.dataobject.NoteLikeDO;
import com.quanxiaoha.xiaohashu.note.biz.domain.mapper.NoteLikeDOMapper;
import com.quanxiaoha.xiaohashu.note.biz.model.dto.LikeUnlikeNoteMqDTO;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.client.consumer.DefaultMQPushConsumer;
import org.apache.rocketmq.client.consumer.listener.ConsumeConcurrentlyStatus;
import org.apache.rocketmq.client.consumer.listener.ConsumeOrderlyStatus;
import org.apache.rocketmq.client.consumer.listener.MessageListenerConcurrently;
import org.apache.rocketmq.client.consumer.listener.MessageListenerOrderly;
import org.apache.rocketmq.client.exception.MQClientException;
import org.apache.rocketmq.common.consumer.ConsumeFromWhere;
import org.apache.rocketmq.common.protocol.heartbeat.MessageModel;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

@Component
@Slf4j
public class LikeUnlikeNoteConsumer {

    @Value("${rocketmq.name-server}")
    private String namesrvAddr;

    private DefaultMQPushConsumer consumer;

    // 每秒创建 1000 个令牌
    private RateLimiter rateLimiter = RateLimiter.create(1000);

    @Bean
    public DefaultMQPushConsumer mqPushConsumer(NoteLikeDOMapper noteLikeDOMapper) throws MQClientException {
        // Group 组
        String group = "xiaohashu_group_" + MQConstants.TOPIC_LIKE_OR_UNLIKE;

        // 创建一个新的 DefaultMQPushConsumer 实例，并指定消费者的消费组名
        consumer = new DefaultMQPushConsumer(group);

        // 设置 RocketMQ 的 NameServer 地址
        consumer.setNamesrvAddr(namesrvAddr);

        // 订阅指定的主题，并设置主题的订阅规则（"*" 表示订阅所有标签的消息）
        consumer.subscribe(MQConstants.TOPIC_LIKE_OR_UNLIKE, "*");

        // 设置消费者消费消息的起始位置，如果队列中没有消息，则从最新的消息开始消费。
        consumer.setConsumeFromWhere(ConsumeFromWhere.CONSUME_FROM_LAST_OFFSET);

        // 设置消息消费模式，这里使用集群模式 (CLUSTERING)
        consumer.setMessageModel(MessageModel.CLUSTERING);

        // 设置每批次消费的最大消息数量，这里设置为 30，表示每次拉取时最多消费 30 条消息
        consumer.setConsumeMessageBatchMaxSize(30);

        // 注册消息监听器
        consumer.registerMessageListener((MessageListenerOrderly) (msgs, context) -> {
            log.info("==> 本批次消息大小: {}", msgs.size());
            try {
                rateLimiter.acquire();
                // 批量解析json
                List<LikeUnlikeNoteMqDTO> likeUnlikeNoteMqDTOList = null;
                msgs.forEach(message -> {
                    String body = new String(message.getBody());
                    likeUnlikeNoteMqDTOList.add(JsonUtils.parseObject(body, LikeUnlikeNoteMqDTO.class));
                });

                /*// 建立用户id - dto 映射
                Map<Long, List<LikeUnlikeNoteMqDTO>> groupMap = likeUnlikeNoteMqDTOList.stream().collect(Collectors.groupingBy(LikeUnlikeNoteMqDTO::getUserId));
                List<LikeUnlikeNoteMqDTO> finalOperations = new ArrayList<>();
                groupMap.forEach((userId, bodys) -> {
                    // 对每个用户操作的笔记按noteId分组
                    Map<Long, List<LikeUnlikeNoteMqDTO>> noteMap = bodys.stream().collect(Collectors.groupingBy(LikeUnlikeNoteMqDTO::getNoteId));
                    noteMap.forEach((noteId, operations) -> {
                        // 奇数个操作，取最后一个
                        if (operations.size() % 2 == 1) {
                            finalOperations.add(operations.get(operations.size() - 1));
                        }
                    });
                });*/

                // 流式写法
                List<LikeUnlikeNoteMqDTO> finalOperations = likeUnlikeNoteMqDTOList.stream()
                        .collect(Collectors.groupingBy(LikeUnlikeNoteMqDTO::getUserId))
                        .values().stream()
                        .flatMap(dtoList -> dtoList.stream()
                                .collect(Collectors.groupingBy(LikeUnlikeNoteMqDTO::getNoteId))
                                .values().stream()
                                .filter(list -> list.size() % 2 == 1)
                                .map(list -> list.get(list.size() - 1)))
                        .collect(Collectors.toList());

                if (CollUtil.isNotEmpty(finalOperations)) {
                    log.info("==> 最终操作: {}", finalOperations);
                    List<NoteLikeDO> noteLikeDOList = finalOperations.stream()
                            .map(dto -> NoteLikeDO.builder()
                                    .userId(dto.getUserId())
                                    .noteId(dto.getNoteId())
                                    .createTime(dto.getCreateTime())
                                    .status(dto.getType())
                                    .build())
                            .toList();

                    noteLikeDOMapper.batchUpsert(noteLikeDOList);
                }

                // 手动 ACK，告诉 RocketMQ 这批次消息消费成功
                return ConsumeOrderlyStatus.SUCCESS;
            } catch (Exception e) {
                log.error("消费消息异常: {}", e.getMessage());
                return ConsumeOrderlyStatus.SUSPEND_CURRENT_QUEUE_A_MOMENT;
            }
        });

        consumer.start();
        return consumer;
    }
}