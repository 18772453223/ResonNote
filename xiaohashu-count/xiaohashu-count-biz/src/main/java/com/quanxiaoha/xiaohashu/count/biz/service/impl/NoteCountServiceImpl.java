package com.quanxiaoha.xiaohashu.count.biz.service.impl;

import cn.hutool.core.collection.CollUtil;
import cn.hutool.core.util.RandomUtil;
import com.google.common.collect.Maps;
import com.quanxiaoha.framework.common.response.Response;
import com.quanxiaoha.xiaohashu.count.biz.constant.RedisKeyConstants;
import com.quanxiaoha.xiaohashu.count.biz.domain.dataobject.NoteCountDO;
import com.quanxiaoha.xiaohashu.count.biz.domain.mapper.NoteCountDOMapper;
import com.quanxiaoha.xiaohashu.count.biz.service.NoteCountService;
import com.quanxiaoha.xiaohashu.count.dto.FindNoteCountsByIdRspDTO;
import com.quanxiaoha.xiaohashu.count.dto.FindNoteCountsByIdsReqDTO;
import jakarta.annotation.Resource;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.RedisOperations;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.core.SessionCallback;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

@Service
@Slf4j
public class NoteCountServiceImpl implements NoteCountService {

    @Resource
    private RedisTemplate<String, Object> redisTemplate;

    @Resource
    private NoteCountDOMapper noteCountDOMapper;

    @Override
    public Response<List<FindNoteCountsByIdRspDTO>> findNotesCountData (FindNoteCountsByIdsReqDTO findNoteCountsByIdsReqDTO) {
        List<Long> noteIds = findNoteCountsByIdsReqDTO.getNoteIds();

        List<String> noteCountRedisKeys = noteIds.stream()
                .map(RedisKeyConstants::buildCountNoteKey)
                .toList();
        // 1.从redis hash中获取各个field的数据
        List<Object> noteCounts = getNoteCountsFromRedisHash(noteCountRedisKeys);
        List<Long> needQueryNoteIds = new ArrayList<>();

        List<FindNoteCountsByIdRspDTO> findNoteCountsByIdRspDTOS = new ArrayList<>();
        // 2.存在两种情况，第一种数据对应的field不存在，添加到需要查库的id列表中，第二种则是redis中数据不存在，也需要加入
        for (int i = 0; i < noteIds.size(); i++) {
            Long noteId = noteIds.get(i);
            List<Integer> fieldCount = (List<Integer>) noteCounts.get(i);

            // 如果redis中数据不存在
            if (fieldCount == null) {
                needQueryNoteIds.add(noteId);
                findNoteCountsByIdRspDTOS.add(new FindNoteCountsByIdRspDTO(noteId, null, null, null));
                continue;
            }

            Integer likeTotal = fieldCount.get(0);
            Integer commentTotal = fieldCount.get(1);
            Integer collectTotal = fieldCount.get(2);

            // 如果某个field为null，则加入需要查询的id列表
            if (Objects.isNull(likeTotal) || Objects.isNull(commentTotal) || Objects.isNull(collectTotal)) {
                needQueryNoteIds.add(noteId);
            }

            findNoteCountsByIdRspDTOS.add(FindNoteCountsByIdRspDTO.builder()
                    .noteId(noteId)
                    .collectTotal(Objects.isNull(collectTotal) ? null : Long.valueOf(collectTotal))
                    .likeTotal(Objects.isNull(likeTotal) ? null : Long.valueOf(likeTotal))
                    .commentTotal(Objects.isNull(commentTotal) ? null : Long.valueOf(commentTotal))
                    .build());
        }

        // 说明无需查库
        if (CollUtil.isEmpty(needQueryNoteIds)) {
            return Response.success(findNoteCountsByIdRspDTOS);
        }

        List<NoteCountDO> noteCountDOs = noteCountDOMapper.selectByNoteIds(needQueryNoteIds);

        if (CollUtil.isNotEmpty(noteCountDOs)) {
            Map<Long, NoteCountDO> noteIdAndDOMap = noteCountDOs.stream()
                    .collect(Collectors.toMap(NoteCountDO::getNoteId, v -> v));

            // 同步数据到 redis
            syncNoteHash2Redis(findNoteCountsByIdRspDTOS, noteIdAndDOMap);

            for (FindNoteCountsByIdRspDTO findNoteCountsByIdRspDTO : findNoteCountsByIdRspDTOS) {
                Long noteId = findNoteCountsByIdRspDTO.getNoteId();
                if (noteIdAndDOMap.containsKey(noteId)) {
                    NoteCountDO noteCountDO = noteIdAndDOMap.get(noteId);

                    Long likeTotal = noteCountDO.getLikeTotal();
                    Long collectTotal = noteCountDO.getCollectTotal();
                    Long commentTotal = noteCountDO.getCommentTotal();

                    if (Objects.isNull(findNoteCountsByIdRspDTO.getCollectTotal())) {
                        findNoteCountsByIdRspDTO.setCollectTotal(collectTotal);
                    }
                    if (Objects.isNull(findNoteCountsByIdRspDTO.getLikeTotal())) {
                        findNoteCountsByIdRspDTO.setLikeTotal(likeTotal);
                    }
                    if (Objects.isNull(findNoteCountsByIdRspDTO.getCommentTotal())) {
                        findNoteCountsByIdRspDTO.setCommentTotal(commentTotal);
                    }
                }
            }
        }

        return Response.success(findNoteCountsByIdRspDTOS);
    }

    private List<Object> getNoteCountsFromRedisHash(List<String> noteCountRedisKeys) {
        return redisTemplate.executePipelined(new SessionCallback<>() {
            @Override
            public Object execute(RedisOperations operations) {
                noteCountRedisKeys.forEach(key -> {
                    operations.opsForHash().multiGet(key, List.of(RedisKeyConstants.FIELD_LIKE_TOTAL,
                            RedisKeyConstants.FIELD_COMMENT_TOTAL,
                            RedisKeyConstants.FIELD_COLLECT_TOTAL)
                    );

                });
                return null;
            }
        });
    }

    private void syncNoteHash2Redis(List<FindNoteCountsByIdRspDTO> findNoteCountsByIdRspDTOS, Map<Long, NoteCountDO> noteIdAndDOMap) {
        // 将笔记计数同步到 Redis 中
        redisTemplate.executePipelined(new SessionCallback<>() {
            @Override
            public Object execute(RedisOperations operations) {
                // 循环已构建好的返参 DTO 集合
                for (FindNoteCountsByIdRspDTO findNoteCountsByIdRspDTO : findNoteCountsByIdRspDTOS) {
                    Long likeTotal = findNoteCountsByIdRspDTO.getLikeTotal();
                    Long collectTotal = findNoteCountsByIdRspDTO.getCollectTotal();
                    Long commentTotal = findNoteCountsByIdRspDTO.getCommentTotal();

                    // 若当前 DTO 的所有计数都不为空，则无需同步 Hash
                    if (Objects.nonNull(likeTotal) && Objects.nonNull(collectTotal) && Objects.nonNull(commentTotal)) {
                        continue;
                    }
                    // 否则，若有任意一个 Field 计数为空，则需要同步对应的 Field
                    Long noteId = findNoteCountsByIdRspDTO.getNoteId();
                    // 构建 Hash Key
                    String noteCountHashKey = RedisKeyConstants.buildCountNoteKey(noteId);

                    // 设置 Field 计数
                    Map<String, Long> countMap = Maps.newHashMap();
                    NoteCountDO noteCountDO = noteIdAndDOMap.get(noteId);

                    if (Objects.isNull(likeTotal)) {
                        countMap.put(RedisKeyConstants.FIELD_LIKE_TOTAL, noteCountDO.getLikeTotal());
                    }
                    if (Objects.isNull(collectTotal)) {
                        countMap.put(RedisKeyConstants.FIELD_COLLECT_TOTAL, noteCountDO.getCollectTotal());
                    }
                    if (Objects.isNull(commentTotal)) {
                        countMap.put(RedisKeyConstants.FIELD_COMMENT_TOTAL, noteCountDO.getCommentTotal());
                    }

                    // 批量添加 Hash 的计数 Field
                    operations.opsForHash().putAll(noteCountHashKey, countMap);

                    // 设置随机过期时间 (1小时以内)
                    long expireTime = 60*30 + RandomUtil.randomInt(60 * 30);
                    operations.expire(noteCountHashKey, expireTime, TimeUnit.SECONDS);
                }

                return null;
            }
        });
    }
}
