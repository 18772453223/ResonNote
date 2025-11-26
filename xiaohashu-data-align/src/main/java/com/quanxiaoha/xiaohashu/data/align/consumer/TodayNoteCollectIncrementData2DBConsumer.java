package com.quanxiaoha.xiaohashu.data.align.consumer;

import com.quanxiaoha.framework.common.util.JsonUtils;
import com.quanxiaoha.framework.common.util.RedisLuaScriptUtils;
import com.quanxiaoha.xiaohashu.data.align.constant.MQConstants;
import com.quanxiaoha.xiaohashu.data.align.constant.RedisKeyConstants;
import com.quanxiaoha.xiaohashu.data.align.constant.TableConstants;
import com.quanxiaoha.xiaohashu.data.align.domain.mapper.InsertRecordMapper;
import com.quanxiaoha.xiaohashu.data.align.model.dto.CollectUncollectNoteMqDTO;
import jakarta.annotation.Resource;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.spring.annotation.RocketMQMessageListener;
import org.apache.rocketmq.spring.core.RocketMQListener;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.util.Collections;
import java.util.Objects;


@Component
@RocketMQMessageListener(consumerGroup = "xiaohashu_group_data_align_" + MQConstants.TOPIC_COUNT_NOTE_COLLECT, // Group 组
        topic = MQConstants.TOPIC_COUNT_NOTE_COLLECT // 主题 Topic
)
@Slf4j
public class TodayNoteCollectIncrementData2DBConsumer implements RocketMQListener<String> {

    @Resource
    private RedisTemplate<String, Object> redisTemplate;

    @Resource
    private InsertRecordMapper insertRecordMapper;

    @Resource
    private TransactionTemplate transactionTemplate;

    @Value("${table.shards}")
    private int tableShards;

    @Override
    public void onMessage(String body) {
        log.info("## TodayNoteCollectIncrementData2DBConsumer 消费到了 MQ: {}", body);

        // 消息体 JSON 字符串转 DTO
        CollectUncollectNoteMqDTO collectUnCollectNoteMqDTO = JsonUtils.parseObject(body, CollectUncollectNoteMqDTO.class);

        if (Objects.isNull(collectUnCollectNoteMqDTO)) return;

        // 被收藏、取消收藏的笔记 ID
        Long noteId = collectUnCollectNoteMqDTO.getNoteId();
        // 笔记的发布者 ID
        Long noteCreatorId = collectUnCollectNoteMqDTO.getNoteCreatorId();

        // 今日日期
        String date = LocalDate.now()
                .format(DateTimeFormatter.ofPattern("yyyyMMdd")); // 转字符串

        String bloomNoteIdKey = RedisKeyConstants.buildBloomUserNoteCollectNoteIdListKey(date);

        Long result = RedisLuaScriptUtils.execute(redisTemplate, Long.class, "/lua/bloom_today_note_like_check.lua", bloomNoteIdKey, noteId);
        RedisScript<Long> bloomAddScript = RedisScript.of("return redis.call('BF.ADD', KEYS[1], ARGV[1])", Long.class);

        if (Objects.equals(result, 0L)) {
            // 根据分片总数，取模，分别获取对应的分片序号
            Long noteIdHashKey = noteId % tableShards;
            try {
                insertRecordMapper.insert2DataAlignNoteCollectCountTempTable(TableConstants.buildTableNameSuffix(date, noteIdHashKey), noteId);
            } catch (Exception e) {
                log.error(" ", e);
            }
            redisTemplate.execute(bloomAddScript, Collections.singletonList(bloomNoteIdKey), noteId);
        }

        String bloomUserIdKey = RedisKeyConstants.buildBloomUserNoteCollectUserIdListKey(date);

        Long result1 = RedisLuaScriptUtils.execute(redisTemplate, Long.class, "/lua/bloom_today_note_like_check.lua", bloomUserIdKey, noteCreatorId);

        if (Objects.equals(result1, 0L)) {
            // 根据分片总数，取模，分别获取对应的分片序号
            Long noteCreatorIdHashKey = noteCreatorId % tableShards;
            try {
                insertRecordMapper.insert2DataAlignUserCollectCountTempTable(TableConstants.buildTableNameSuffix(date, noteCreatorIdHashKey), noteCreatorId);
            } catch (Exception e) {
                log.error(" ", e);
            }
            redisTemplate.execute(bloomAddScript, Collections.singletonList(bloomUserIdKey), noteCreatorId);
        }
    }
}

