package com.quanxiaoha.xiaohashu.note.biz.consumer;

import com.alibaba.druid.util.StringUtils;
import com.alibaba.nacos.shaded.com.google.common.util.concurrent.RateLimiter;
import com.quanxiaoha.framework.common.util.JsonUtils;
import com.quanxiaoha.xiaohashu.note.biz.constant.MQConstants;
import com.quanxiaoha.xiaohashu.note.biz.domain.dataobject.NoteCollectionDO;
import com.quanxiaoha.xiaohashu.note.biz.domain.mapper.NoteCollectionDOMapper;
import com.quanxiaoha.xiaohashu.note.biz.model.dto.CollectUncollectNoteMqDTO;
import jakarta.annotation.Resource;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.client.producer.SendCallback;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.common.message.Message;
import org.apache.rocketmq.spring.annotation.ConsumeMode;
import org.apache.rocketmq.spring.annotation.RocketMQMessageListener;
import org.apache.rocketmq.spring.core.RocketMQListener;
import org.apache.rocketmq.spring.core.RocketMQTemplate;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.stereotype.Component;

import java.util.Objects;

@Component
@RocketMQMessageListener(topic = MQConstants.TOPIC_COLLECT_OR_UNCOLLECT,
    consumerGroup = "xiaohashu_group_" + MQConstants.TOPIC_COLLECT_OR_UNCOLLECT,
    consumeMode = ConsumeMode.ORDERLY)
@Slf4j

public class CollectUncollectNoteConsumer implements RocketMQListener<Message> {

    private RateLimiter rateLimiter = RateLimiter.create(5000);

    @Resource
    private NoteCollectionDOMapper noteCollectionDOMapper;

    @Resource
    private RocketMQTemplate rocketMQTemplate;

    @Override
    public void onMessage (Message message) {
        rateLimiter.acquire();
        String tag = message.getTags();
        String bodyStr = new String(message.getBody());

        if (StringUtils.equals(tag, MQConstants.TAG_COLLECT)) {
            handleCollectNoteMessage(bodyStr);
        } else if (StringUtils.equals(tag, MQConstants.TAG_UNCOLLECT)) {
            handleUncollectNoteMessage(bodyStr);
        }
    }

    private void handleUncollectNoteMessage (String bodyStr) {
        CollectUncollectNoteMqDTO collectUnCollectNoteMqDTO = JsonUtils.parseObject(bodyStr, CollectUncollectNoteMqDTO.class);
        Long userId = collectUnCollectNoteMqDTO.getUserId();
        Long noteId = collectUnCollectNoteMqDTO.getNoteId();

        NoteCollectionDO noteCollectionDO = NoteCollectionDO.builder()
                .userId(userId)
                .noteId(noteId)
                .status(collectUnCollectNoteMqDTO.getType())
                .build();

        int count = noteCollectionDOMapper.update2UncollectByUserIdAndNoteId(noteCollectionDO);
        if (count == 0) return;

        // 删除数据库成功后，发送计数 MQ
        org.springframework.messaging.Message<String> message = MessageBuilder.withPayload(bodyStr).build();
        rocketMQTemplate.asyncSend(MQConstants.TOPIC_COUNT_NOTE_COLLECT, message, new SendCallback() {
            @Override
            public void onSuccess (SendResult sendResult) {
                log.info("==> 【计数: 笔记收藏】MQ 删除成功，SendResult: {}", sendResult);
            }

            @Override
            public void onException (Throwable throwable) {
                log.info("==> 【计数: 笔记收藏】MQ 删除异常: {}", throwable);
            }
        });

    }

    private void handleCollectNoteMessage (String bodyStr) {
        CollectUncollectNoteMqDTO collectUnCollectNoteMqDTO = JsonUtils.parseObject(bodyStr, CollectUncollectNoteMqDTO.class);
        Long curUserId = collectUnCollectNoteMqDTO.getUserId();
        Long noteId = collectUnCollectNoteMqDTO.getNoteId();

        NoteCollectionDO noteCollectionDO = NoteCollectionDO.builder()
            .userId(curUserId)
            .noteId(noteId)
            .createTime(collectUnCollectNoteMqDTO.getCreateTime())
            .status(collectUnCollectNoteMqDTO.getType())
            .build();

        int count = noteCollectionDOMapper.upsert(noteCollectionDO);
        if (count == 0) return;

        // 更新数据库成功后，发送计数 MQ
        org.springframework.messaging.Message<String> message = MessageBuilder.withPayload(bodyStr).build();
        rocketMQTemplate.asyncSend(MQConstants.TOPIC_COUNT_NOTE_COLLECT, message, new SendCallback() {
            @Override
            public void onSuccess (SendResult sendResult) {
                log.info("==> 【计数: 笔记收藏】MQ 发送成功，SendResult: {}", sendResult);
            }

            @Override
            public void onException (Throwable throwable) {
                log.info("==> 【计数: 笔记收藏】MQ 发送异常: {}", throwable);
            }
        });
    }
}
