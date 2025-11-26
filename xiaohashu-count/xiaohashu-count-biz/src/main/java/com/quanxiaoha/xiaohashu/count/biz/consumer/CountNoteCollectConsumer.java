package com.quanxiaoha.xiaohashu.count.biz.consumer;

import com.github.phantomthief.collection.BufferTrigger;
import com.google.common.collect.Maps;
import com.quanxiaoha.framework.common.util.JsonUtils;
import com.quanxiaoha.xiaohashu.count.biz.constant.MQConstants;
import com.quanxiaoha.xiaohashu.count.biz.constant.RedisKeyConstants;
import com.quanxiaoha.xiaohashu.count.biz.enums.CollectUncollectNoteTypeEnum;
import com.quanxiaoha.xiaohashu.count.biz.model.dto.CountCollectUncollectNoteMqDTO;
import jakarta.annotation.Resource;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.client.producer.SendCallback;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.spring.annotation.RocketMQMessageListener;
import org.apache.rocketmq.spring.core.RocketMQListener;
import org.apache.rocketmq.spring.core.RocketMQTemplate;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.messaging.Message;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

@Slf4j
@Component
@RocketMQMessageListener(topic = MQConstants.TOPIC_COUNT_NOTE_COLLECT,
        consumerGroup = "xiaohashu_group_" + MQConstants.TOPIC_COUNT_NOTE_COLLECT)
public class CountNoteCollectConsumer implements RocketMQListener<String> {

    @Resource
    private RedisTemplate<String, Object> redisTemplate;
    @Resource
    private RocketMQTemplate rocketMQTemplate;

    private BufferTrigger<String> bufferTrigger = BufferTrigger.<String>batchBlocking()
            .bufferSize(50000) // 缓存队列的最大容量
            .batchSize(1000)   // 一批次最多聚合 1000 条
            .linger(Duration.ofSeconds(1)) // 多久聚合一次
            .setConsumerEx(this::consumeMessage) // 设置消费者方法
            .build();

    @Override
    public void onMessage(String body) {
        // 往 bufferTrigger 中添加元素
        bufferTrigger.enqueue(body);
    }

    private void consumeMessage (List<String> bodys) {
        List<CountCollectUncollectNoteMqDTO> countCollectUncollectNoteMqDTOList = bodys.stream()
                .map(body -> JsonUtils.parseObject(body, CountCollectUncollectNoteMqDTO.class))
                .toList();

        Map<Long, List<CountCollectUncollectNoteMqDTO>> groupMap = countCollectUncollectNoteMqDTOList.stream()
                .collect(Collectors.groupingBy(CountCollectUncollectNoteMqDTO::getNoteId));

        Map<Long, Integer> countMap = Maps.newHashMap();
        for (Map.Entry<Long, List<CountCollectUncollectNoteMqDTO>> entry: groupMap.entrySet()) {
            List<CountCollectUncollectNoteMqDTO> dtoList = entry.getValue();
            Long noteId = entry.getKey();

            Integer finalCount = 0;

            for (CountCollectUncollectNoteMqDTO dto: dtoList) {
                Integer type = dto.getType();
                CollectUncollectNoteTypeEnum collectUncollectNoteTypeEnum = CollectUncollectNoteTypeEnum.valueOf(type);

                switch (collectUncollectNoteTypeEnum) {
                    case COLLECT -> finalCount += 1;
                    case UNCOLLECT -> finalCount -= 1;
                }

                countMap.put(noteId, finalCount);
            }
        }

        // 载入hash
        countMap.forEach((noteId, count) -> {
            String noteCollectKey = RedisKeyConstants.buildCountNoteKey(noteId);
            redisTemplate.opsForHash().increment(noteCollectKey, RedisKeyConstants.FIELD_COLLECT_TOTAL, count);
        });

        Message<String> message = MessageBuilder.withPayload(JsonUtils.toJsonString(countMap)).build();

        rocketMQTemplate.asyncSend(MQConstants.TOPIC_COUNT_NOTE_COLLECT_2_DB, message, new SendCallback() {
            @Override
            public void onSuccess (SendResult sendResult) {
                log.info("==>计数同步数据库成功：{}", sendResult);
            }

            @Override
            public void onException (Throwable throwable) {
                log.info("==>计数同步数据库失败：{}", throwable);
            }
        });
    }
}
