package com.quanxiaoha.xiaohashu.note.biz.consumer;

import com.quanxiaoha.framework.common.util.JsonUtils;
import com.quanxiaoha.xiaohashu.note.biz.constant.MQConstants;
import com.quanxiaoha.xiaohashu.note.biz.constant.RedisKeyConstants;
import jakarta.annotation.Resource;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.spring.annotation.RocketMQMessageListener;
import org.apache.rocketmq.spring.core.RocketMQListener;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.stereotype.Component;

import java.util.Arrays;
import java.util.List;

@Component
@RocketMQMessageListener(topic = MQConstants.TOPIC_DELAY_DELETE_NOTE_REDIS_CACHE,
        consumerGroup = "xiaohashu_group_" + MQConstants.TOPIC_DELAY_DELETE_NOTE_REDIS_CACHE)
@Slf4j
public class DelayDeleteNoteRedisCacheConsumer implements RocketMQListener<String> {
    @Resource
    private RedisTemplate<String, Object> redisTemplate;

    @Override
    public void onMessage (String body) {
        try {
            List<Long> noteIdAndUserId = JsonUtils.parseList(body, Long.class);
            Long noteId = noteIdAndUserId.get(0);
            Long userId = noteIdAndUserId.get(1);

            log.info("## 延迟消息消费成功, noteId: {}, userId: {}", noteId, userId);

            String noteDetailKey = RedisKeyConstants.buildNoteDetailKey(noteId);
            String publishedNoteListKey = RedisKeyConstants.buildPublishedNoteListKey(userId);

            redisTemplate.delete(Arrays.asList(noteDetailKey, publishedNoteListKey));
        } catch (Exception e) {
            log.error("", e);
        }
    }
}
