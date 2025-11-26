package com.quanxiaoha.xiaohashu.count.biz.consumer;

import com.alibaba.nacos.shaded.com.google.common.util.concurrent.RateLimiter;
import com.quanxiaoha.framework.common.util.JsonUtils;
import com.quanxiaoha.xiaohashu.count.biz.constant.MQConstants;
import com.quanxiaoha.xiaohashu.count.biz.domain.mapper.NoteCountDOMapper;
import jakarta.annotation.Resource;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.spring.annotation.RocketMQMessageListener;
import org.apache.rocketmq.spring.core.RocketMQListener;
import org.springframework.stereotype.Component;

import java.util.HashMap;
import java.util.Map;

@Slf4j
@Component
@RocketMQMessageListener(consumerGroup = "xiaohashu_group_" + MQConstants.TOPIC_COUNT_NOTE_COLLECT_2_DB,
            topic = MQConstants.TOPIC_COUNT_NOTE_COLLECT_2_DB)
public class CountNoteCollect2DBConsumer implements RocketMQListener<String> {

    private RateLimiter rateLimiter = RateLimiter.create(5000);

    @Resource
    private NoteCountDOMapper noteCountDOMapper;

    @Override
    public void onMessage (String s) {
        rateLimiter.acquire(5000);

        Map<Long, Integer> countMap = new HashMap<>();
        try {
            countMap = JsonUtils.parseMap(s, Long.class, Integer.class);
        } catch (Exception e) {
            log.error("解析字符串失败");
        }

        countMap.forEach((noteId, count) -> noteCountDOMapper.upsertCollectTotalByNoteId(count, noteId));
    }
}
