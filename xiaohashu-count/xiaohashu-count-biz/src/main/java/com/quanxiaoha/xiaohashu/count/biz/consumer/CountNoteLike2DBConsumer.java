package com.quanxiaoha.xiaohashu.count.biz.consumer;

import cn.hutool.core.collection.CollUtil;
import com.alibaba.nacos.shaded.com.google.common.util.concurrent.RateLimiter;
import com.quanxiaoha.framework.common.util.JsonUtils;
import com.quanxiaoha.xiaohashu.count.biz.constant.MQConstants;
import com.quanxiaoha.xiaohashu.count.biz.domain.mapper.NoteCountDOMapper;
import com.quanxiaoha.xiaohashu.count.biz.domain.mapper.UserCountDOMapper;
import com.quanxiaoha.xiaohashu.count.biz.model.dto.AggregationCountLikeUnlikeNoteMqDTO;
import jakarta.annotation.Resource;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.spring.annotation.RocketMQMessageListener;
import org.apache.rocketmq.spring.core.RocketMQListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

@Component
@RocketMQMessageListener(consumerGroup = "xiaohashu_group_" + MQConstants.TOPIC_COUNT_NOTE_LIKE_2_DB,
    topic = MQConstants.TOPIC_COUNT_NOTE_LIKE_2_DB)
@Slf4j
public class CountNoteLike2DBConsumer implements RocketMQListener<String> {

    private RateLimiter rateLimiter = RateLimiter.create(5000);

    @Resource
    private NoteCountDOMapper noteCountDOMapper;

    @Resource
    private UserCountDOMapper userCountDOMapper;

    @Resource
    private TransactionTemplate transactionTemplate;

    @Override
    public void onMessage (String s) {
        rateLimiter.acquire();
        log.info("## 消费到了 MQ 【计数: 笔记点赞数入库】, {}...", s);

        List<AggregationCountLikeUnlikeNoteMqDTO> countInfoList = null;
        try {
            countInfoList = JsonUtils.parseList(s, AggregationCountLikeUnlikeNoteMqDTO.class);
        } catch (Exception e) {
            log.error("## 解析 JSON 字符串异常", e);
        }

        if (CollUtil.isNotEmpty(countInfoList)) {
            countInfoList.forEach(countInfo -> {
                Long creatorId = countInfo.getCreatorId();
                Long noteId = countInfo.getNoteId();
                Integer count = countInfo.getCount();

                transactionTemplate.execute(status -> {
                    try {
                        userCountDOMapper.upsertLikeTotalByUserId(count, creatorId);
                        noteCountDOMapper.upsertLikeTotalByNoteId(count, noteId);
                        return true;
                    } catch (Exception e) {
                        log.error("## 笔记点赞数入库异常", e);
                        status.setRollbackOnly();
                    }
                    return false;
                });
            });
        }
    }
}
