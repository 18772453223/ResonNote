package com.quanxiaoha.xiaohashu.data.align.consumer;

import com.quanxiaoha.framework.common.util.JsonUtils;
import com.quanxiaoha.framework.common.util.RedisLuaScriptUtils;
import com.quanxiaoha.xiaohashu.data.align.constant.MQConstants;
import com.quanxiaoha.xiaohashu.data.align.constant.RedisKeyConstants;
import com.quanxiaoha.xiaohashu.data.align.constant.TableConstants;
import com.quanxiaoha.xiaohashu.data.align.domain.mapper.InsertRecordMapper;
import com.quanxiaoha.xiaohashu.data.align.model.dto.FollowUnfollowMqDTO;
import jakarta.annotation.Resource;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.spring.annotation.RocketMQMessageListener;
import org.apache.rocketmq.spring.core.RocketMQListener;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.stereotype.Component;

import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.util.Collections;
import java.util.Objects;

@Component
@Slf4j
@RocketMQMessageListener(consumerGroup = "xiaohashu_group_data_align_" + MQConstants.TOPIC_COUNT_FOLLOWING,
        topic = MQConstants.TOPIC_COUNT_FOLLOWING)
public class TodayNoteFollowIncrementData2DBConsumer implements RocketMQListener<String> {

    @Resource
    private RedisTemplate<String, Object> redisTemplate;

    @Value("${table.shards}")
    private int tableShards;

    @Resource
    private InsertRecordMapper insertRecordMapper;

    @Override
    public void onMessage (String body) {
        log.info("### TodayNoteFollowIncrementData2DBConsumer consumes body:{}", body);

        FollowUnfollowMqDTO followUnfollowMqDTO = JsonUtils.parseObject(body, FollowUnfollowMqDTO.class);
        if (Objects.isNull(followUnfollowMqDTO)) return;

        Long userId = followUnfollowMqDTO.getUserId();
        Long targetUserId = followUnfollowMqDTO.getTargetUserId();

        String date = LocalDate.now()
                .format(DateTimeFormatter.ofPattern("yyyyMMdd"));
        String bloomFollowKey = RedisKeyConstants.buildBloomUserFollowListKey(date);
        Long result = RedisLuaScriptUtils.execute(redisTemplate, Long.class, "/lua/bloom_today_user_follow_check.lua", bloomFollowKey, userId);

        if (Objects.equals(result, 0L)) {
            long userIdHashKey = userId % tableShards;

            try {
                insertRecordMapper.insert2DataAlignUserFollowingCountTempTable(TableConstants.buildTableNameSuffix(date, userIdHashKey), userId);
            } catch (Exception ex) {
                log.error("", ex);
            }
        }

        RedisScript<Long> bloomAddScript = RedisScript.of("return redis.call('BF.ADD, KEYS[1], ARGV[1])");
        redisTemplate.execute(bloomAddScript, Collections.singletonList(bloomFollowKey), userId);

        // ------------------------- 目标用户的粉丝数变更记录 -------------------------

        String bloomFansKey = RedisKeyConstants.buildBloomUserFansListKey(date);
        Long result1 = RedisLuaScriptUtils.execute(redisTemplate, Long.class, "/lua/bloom_today_user_fans_check.lua", bloomFansKey, targetUserId);

        if (Objects.equals(result1, 0L)) {
            long targetUserIdHashKey = targetUserId % tableShards;

            try {
                insertRecordMapper.insert2DataAlignUserFansCountTempTable(TableConstants.buildTableNameSuffix(date, targetUserIdHashKey), targetUserId);
            } catch (Exception ex) {
                log.error("", ex);
            }
        }

        redisTemplate.execute(bloomAddScript, Collections.singletonList(bloomFansKey), targetUserId);
    }
}
