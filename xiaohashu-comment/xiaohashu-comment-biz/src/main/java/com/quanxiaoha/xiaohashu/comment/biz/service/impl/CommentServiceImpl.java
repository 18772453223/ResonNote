package com.quanxiaoha.xiaohashu.comment.biz.service.impl;

import cn.hutool.core.collection.CollUtil;
import cn.hutool.core.util.RandomUtil;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.google.common.base.Preconditions;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.quanxiaoha.framework.biz.context.holder.LoginUserContextHolder;
import com.quanxiaoha.framework.common.constant.DateConstants;
import com.quanxiaoha.framework.common.exception.BizException;
import com.quanxiaoha.framework.common.response.PageResponse;
import com.quanxiaoha.framework.common.response.Response;
import com.quanxiaoha.framework.common.util.DateUtils;
import com.quanxiaoha.framework.common.util.JsonUtils;
import com.quanxiaoha.xiaohashu.comment.biz.constant.MQConstants;
import com.quanxiaoha.xiaohashu.comment.biz.constant.RedisKeyConstants;
import com.quanxiaoha.xiaohashu.comment.biz.domain.dataobject.CommentDO;
import com.quanxiaoha.xiaohashu.comment.biz.domain.mapper.CommentDOMapper;
import com.quanxiaoha.xiaohashu.comment.biz.domain.mapper.NoteCountDOMapper;
import com.quanxiaoha.xiaohashu.comment.biz.enums.CommentLevelEnum;
import com.quanxiaoha.xiaohashu.comment.biz.enums.ResponseCodeEnum;
import com.quanxiaoha.xiaohashu.comment.biz.model.dto.PublishCommentMqDTO;
import com.quanxiaoha.xiaohashu.comment.biz.model.vo.*;
import com.quanxiaoha.xiaohashu.comment.biz.retry.SendMqRetryHelper;
import com.quanxiaoha.xiaohashu.comment.biz.rpc.DistributedIdGeneratorRpcService;
import com.quanxiaoha.xiaohashu.comment.biz.rpc.KeyValueRpcService;
import com.quanxiaoha.xiaohashu.comment.biz.rpc.UserRpcService;
import com.quanxiaoha.xiaohashu.comment.biz.service.CommentService;
import com.quanxiaoha.xiaohashu.kv.dto.req.FindCommentContentReqDTO;
import com.quanxiaoha.xiaohashu.kv.dto.rsp.FindCommentContentRspDTO;
import com.quanxiaoha.xiaohashu.user.dto.resp.FindUserByIdRspDTO;
import io.micrometer.common.util.StringUtils;
import jakarta.annotation.Resource;
import lombok.extern.slf4j.Slf4j;
import org.apache.logging.log4j.util.Strings;
import org.apache.rocketmq.spring.core.RocketMQTemplate;
import org.springframework.data.redis.core.*;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

@Service
@Slf4j

public class CommentServiceImpl implements CommentService {

    @Resource
    private RocketMQTemplate rocketMQTemplate;

    @Resource
    private SendMqRetryHelper sendMqRetryHelper;

    @Resource
    private DistributedIdGeneratorRpcService distributedIdGeneratorRpcService;

    @Resource
    private KeyValueRpcService keyValueRpcService;

    @Resource
    private UserRpcService userRpcService;

    @Resource
    private NoteCountDOMapper noteCountDOMapper;

    @Resource
    private CommentDOMapper commentDOMapper;

    @Resource
    private RedisTemplate<String, Object> redisTemplate;

    @Resource(name = "taskExecutor")
    private ThreadPoolTaskExecutor threadPoolTaskExecutor;


    /**
     * 评论详情本地缓存
     */
    private static final Cache<Long, String> LOCAL_CACHE = Caffeine.newBuilder()
            .initialCapacity(10000) // 设置初始容量为 10000 个条目
            .maximumSize(10000) // 设置缓存的最大容量为 10000 个条目
            .expireAfterWrite(1, TimeUnit.HOURS) // 设置缓存条目在写入后 1 小时过期
            .build();

    @Override
    public Response<?> publishComment (PublishCommentReqVO publishCommentReqVO) {
        Long noteId = publishCommentReqVO.getNoteId();
        String content = publishCommentReqVO.getContent();
        String imageUrl = publishCommentReqVO.getImageUrl();
        Long replyCommentId = publishCommentReqVO.getReplyCommentId();
        Long curUserId = LoginUserContextHolder.getUserId();

        Preconditions.checkArgument(StringUtils.isNotBlank(content) || StringUtils.isNotBlank(imageUrl), "评论内容及图片不能全为空");

        Long commentId = Long.valueOf(distributedIdGeneratorRpcService.generateCommentId());
        PublishCommentMqDTO publishCommentMqDTO = PublishCommentMqDTO.builder()
                .noteId(noteId)
                .commentId(commentId)
                .content(content)
                .imageUrl(imageUrl)
                .replyCommentId(replyCommentId)
                .createTime(LocalDateTime.now())
                .creatorId(curUserId)
                .build();


        sendMqRetryHelper.asyncSend(MQConstants.TOPIC_PUBLISH_COMMENT, publishCommentMqDTO);

        return Response.success();
    }


    @Override
    public PageResponse<FindCommentItemRspVO> findCommentPageList (FindCommentPageListReqVO findCommentPageListReqVO) {
        Integer pageNo = findCommentPageListReqVO.getPageNo();
        Long noteId = findCommentPageListReqVO.getNoteId();

        String commentKey = RedisKeyConstants.buildNoteCommentTotalKey(noteId);
        Number count = (Number) redisTemplate.opsForHash().get(commentKey, RedisKeyConstants.FIELD_COMMENT_TOTAL);
        long commentTotal = Objects.isNull(count) ? 0L : count.longValue();

        if (Objects.isNull(count)) {
            Long dbCommentTotal = noteCountDOMapper.selectCommentTotalByNoteId(noteId);
            if (Objects.isNull(dbCommentTotal)) {
                throw new BizException(ResponseCodeEnum.COMMENT_NOT_FOUND);
            }

            commentTotal = dbCommentTotal;
            // 异步将评论总数同步到 Redis 中
            threadPoolTaskExecutor.execute(() -> syncNoteCommentTotal2Redis(commentKey, dbCommentTotal));
        }

        if (commentTotal == 0) {
            return PageResponse.success(null, pageNo, 0);
        }

        long pageSize = 10L;
        List<CommentDO> oneLevelCommentDOList = new ArrayList<>();
        List<FindCommentItemRspVO> findCommentItemRspVOList = new ArrayList<>();
        // 分页获取一级评论
        long offset = PageResponse.getOffset(pageNo, pageSize);

        String commentZSetKey = RedisKeyConstants.buildCommentListKey(noteId);
        boolean hasKey = redisTemplate.hasKey(commentZSetKey);

        if (!hasKey) {
            threadPoolTaskExecutor.execute(() -> syncHeatComments2Redis(commentZSetKey, noteId));
        }

        if (hasKey && offset < 500) {
            // 从zset获取分页的commentId
            Set<Object> commentIds = redisTemplate.opsForZSet().reverseRangeByScore(commentZSetKey, -Double.MAX_VALUE, Double.MAX_VALUE, offset, pageSize);
            if (CollUtil.isNotEmpty(commentIds)) {
                List<Object> commentIdList = new ArrayList<>(commentIds);

                // 查本地缓存
                List<Long> localCacheExpiredCommentIds = new ArrayList<>();
                List<Long> localCacheKeys = commentIdList.stream()
                        .map(commentId -> Long.valueOf(commentId.toString()))
                        .toList();

                Map<Long, String> localCacheData = LOCAL_CACHE.getAll(localCacheKeys, missingKeys -> {
                    Map<Long, String> missingData = new HashMap<>();
                    missingKeys.forEach(missingKey -> {
                        localCacheExpiredCommentIds.add(missingKey);
                        // 防止缓存穿透
                        missingData.put(missingKey, Strings.EMPTY);
                    });

                    return missingData;
                });


                if (CollUtil.size(localCacheExpiredCommentIds) != commentIdList.size()) {
                    for (String value: localCacheData.values()) {
                        if (StringUtils.isNotBlank(value)) {
                            FindCommentItemRspVO findCommentItemRspVO = JsonUtils.parseObject(value, FindCommentItemRspVO.class);
                            findCommentItemRspVOList.add(findCommentItemRspVO);
                        }
                    }
                }

                if (CollUtil.size(localCacheExpiredCommentIds) == 0) {
                    if (CollUtil.isNotEmpty(findCommentItemRspVOList)) {
                        setCommentCountData(findCommentItemRspVOList, localCacheExpiredCommentIds);
                    }
                    return PageResponse.success(findCommentItemRspVOList, pageNo, commentTotal);
                }

                List<String> commentIdKey = commentIdList.stream()
                        .map(commentId -> RedisKeyConstants.buildCommentDetailKey(commentId))
                        .toList();

                List<Object> commentDetailStrList = redisTemplate.opsForValue().multiGet(commentIdKey);

                // 由于采用随机ttl，可能部分id找不到值
                List<Long> expiredCommentIds = new ArrayList<>();
                for (int i = 0; i < commentDetailStrList.size(); i++) {
                    String commentDetailStr = (String) commentDetailStrList.get(i);
                    if (Objects.nonNull(commentDetailStr)) {
                        FindCommentItemRspVO findCommentItemRspVO = JsonUtils.parseObject(commentDetailStr, FindCommentItemRspVO.class);
                        findCommentItemRspVOList.add(findCommentItemRspVO);
                    } else {
                        expiredCommentIds.add(Long.valueOf(commentIdList.get(i).toString()));
                    }
                }

                if (CollUtil.isNotEmpty(findCommentItemRspVOList)) {
                    setCommentCountData(findCommentItemRspVOList, expiredCommentIds);
                }

                if (CollUtil.isNotEmpty(expiredCommentIds)) {
                    List<CommentDO> commentDOList = commentDOMapper.selectByCommentIds(expiredCommentIds);
                    getCommentDataAndSync2Redis(commentDOList, findCommentItemRspVOList, noteId);
                }
            }
            // 按热度排序
            findCommentItemRspVOList = findCommentItemRspVOList.stream()
                    .sorted(Comparator.comparing(FindCommentItemRspVO::getHeat).reversed())
                    .collect(Collectors.toList());

            syncCommentDetail2LocalCache(findCommentItemRspVOList);
            return PageResponse.success(findCommentItemRspVOList, pageNo, commentTotal);
        }

        // 数据库查询
        oneLevelCommentDOList = commentDOMapper.selectPageList(noteId, offset, pageSize);

        if (CollUtil.isEmpty(oneLevelCommentDOList)) {
            return PageResponse.success(null, pageNo, commentTotal);
        }


        getCommentDataAndSync2Redis(oneLevelCommentDOList, findCommentItemRspVOList, noteId);
        syncCommentDetail2LocalCache(findCommentItemRspVOList);
        return PageResponse.success(findCommentItemRspVOList, pageNo, commentTotal);
    }

    @Override
    public PageResponse<FindChildCommentItemRspVO> findChildCommentPageList (FindChildCommentPageListReqVO findChildCommentPageListReqVO) {
        Long parentCommentId = findChildCommentPageListReqVO.getParentCommentId();
        Integer pageNo = findChildCommentPageListReqVO.getPageNo();
        Long noteId = null;
        List<FindChildCommentItemRspVO> findChildCommentItemRspVOList = new ArrayList<>();

        // 从缓存中读数
        String redisCountKey = RedisKeyConstants.buildCountCommentKey(parentCommentId);
        Number redisCount = (Number) redisTemplate.opsForHash().get(redisCountKey, RedisKeyConstants.FIELD_CHILD_COMMENT_TOTAL);
        long count = Objects.isNull(redisCount) ? 0L : redisCount.longValue();

        // 从数据库中读数
        if (Objects.isNull(redisCount)) {
            Long dbCount = commentDOMapper.selectChildCommentTotalById(parentCommentId);

            if (Objects.isNull(dbCount)) {
                throw new BizException(ResponseCodeEnum.COMMENT_NOT_FOUND);
            }
            count = dbCount;
            threadPoolTaskExecutor.execute(() -> syncCommentCount2Redis(redisCountKey, dbCount));
        }

        if (count == 0) return PageResponse.success(null, pageNo, count);

        long pageSize = 6;
        // +1 是因为页面本身就展示一条二级评论
        long offset = PageResponse.getOffset(pageNo, pageSize) + 1;

        String childCommentZSetKey = RedisKeyConstants.buildChildCommentListKey(parentCommentId);
        boolean hasKey = redisTemplate.hasKey(childCommentZSetKey);

        if (!hasKey) {
            threadPoolTaskExecutor.execute(() -> syncChildComment2Redis(childCommentZSetKey, parentCommentId));
        }
        
        
        if (hasKey && offset < pageSize * 10) {
            Set<Object> childCommentIdSet = redisTemplate.opsForZSet().rangeByScore(childCommentZSetKey, 0, Double.MAX_VALUE, offset, pageSize);
            if (CollUtil.isNotEmpty(childCommentIdSet)) {
                List<Object> childCommentIdList = new ArrayList<>(childCommentIdSet);
                List<String> childCommentDetailKey = childCommentIdList.stream()
                        .map(RedisKeyConstants::buildCommentDetailKey)
                        .toList();

                List<Object> childCommentDetailStrList = redisTemplate.opsForValue().multiGet(childCommentDetailKey);
                List<Long> expiredCommentIds = new ArrayList<>();

                for (int i = 0; i < childCommentDetailStrList.size(); i++) {
                    String jsonStr = (String) childCommentDetailStrList.get(i);
                    Long commentId = Long.valueOf(childCommentIdList.get(i).toString());

                    if (Objects.nonNull(jsonStr)) {
                        FindChildCommentItemRspVO findChildCommentItemRspVO = JsonUtils.parseObject(jsonStr, FindChildCommentItemRspVO.class);
                        findChildCommentItemRspVOList.add(findChildCommentItemRspVO);
                    } else {
                        expiredCommentIds.add(commentId);
                    }
                }

                // 封装计数
                if (CollUtil.isNotEmpty(findChildCommentItemRspVOList)) {
                    setChildCommentCountData(findChildCommentItemRspVOList, expiredCommentIds);
                }

                // 如果缓存中有不存在的id，查询数据库并同步
                if (CollUtil.isNotEmpty(expiredCommentIds)) {
                    List<CommentDO> commentDOList = commentDOMapper.selectByCommentIds(expiredCommentIds);
                    getChildCommentDataAndSync2Redis(commentDOList, findChildCommentItemRspVOList);
                }

                findChildCommentItemRspVOList = findChildCommentItemRspVOList.stream()
                        .sorted(Comparator.comparing(FindChildCommentItemRspVO::getCommentId))
                        .collect(Collectors.toList());

                return PageResponse.success(findChildCommentItemRspVOList, pageNo, count);
            }
        }


        List<CommentDO> childPageList = commentDOMapper.selectChildPageList(parentCommentId, offset, pageSize);
        if (CollUtil.isEmpty(childPageList)) {
            return PageResponse.success(null, pageNo, count);
        }
        getChildCommentDataAndSync2Redis(childPageList, findChildCommentItemRspVOList);
        return PageResponse.success(findChildCommentItemRspVOList, pageNo, count);
    }

    @Override
    public Response<?> likeComment (LikeCommentReqVO likeCommentReqVO) {
        return null;
    }

    private void getChildCommentDataAndSync2Redis (List<CommentDO> childPageList, List<FindChildCommentItemRspVO> findChildCommentItemRspVOList) {
        // 构建参数, 多个评论可能为一个user所发，去要去重
        Set<Long> userIds = new HashSet<>();
        List<FindCommentContentReqDTO> findCommentContentReqDTOS = new ArrayList<>();
        Long noteId = null;
        for (CommentDO commentDO: childPageList) {
            noteId = commentDO.getNoteId();
            userIds.add(commentDO.getUserId());
            if (Boolean.FALSE.equals(commentDO.getIsContentEmpty()) ) {
                findCommentContentReqDTOS.add(FindCommentContentReqDTO.builder()
                        .yearMonth(DateConstants.DATE_FORMAT_Y_M.format(commentDO.getCreateTime()))
                        .contentId(commentDO.getContentUuid())
                        .build()
                );
            }

            Long replyUserId = commentDO.getReplyUserId();
            Long parentId = commentDO.getParentId();
            // 说明二级评论回复二级评论，需要获取回复者的信息
            if (!Objects.equals(replyUserId, parentId)) {
                userIds.add(replyUserId);
            }
        }

        List<FindUserByIdRspDTO> userInfoList = userRpcService.findByIds(userIds.stream().toList());
        Map<Long, FindUserByIdRspDTO> userMap = null;
        if (CollUtil.isNotEmpty(userInfoList)) {
            userMap = userInfoList.stream()
                    .collect(Collectors.toMap(FindUserByIdRspDTO::getId, userInfo -> userInfo));
        }

        List<FindCommentContentRspDTO> commentContentList = keyValueRpcService.batchFindCommentContent(noteId, findCommentContentReqDTOS);
        Map<String, String> contentMap = null;
        if (CollUtil.isNotEmpty(commentContentList)) {
            contentMap = commentContentList.stream()
                    .collect(Collectors.toMap(FindCommentContentRspDTO::getContentId, commentContent -> commentContent.getContent()));
        }

        for (CommentDO commentDO: childPageList) {
            FindChildCommentItemRspVO findChildCommentItemRspVO = FindChildCommentItemRspVO.builder()
                    .commentId(commentDO.getId())
                    .userId(commentDO.getUserId())
                    .imageUrl(commentDO.getImageUrl())
                    .createTime(DateUtils.formatRelativeTime(commentDO.getCreateTime()))
                    .likeTotal(commentDO.getLikeTotal())
                    .replyUserId(commentDO.getReplyUserId())
                    .build();

            Long userId = commentDO.getUserId();
            if (CollUtil.isNotEmpty(userMap)) {
                FindUserByIdRspDTO userInfo = userMap.get(userId);
                if (Objects.nonNull(userInfo)) {
                    findChildCommentItemRspVO.setNickname(userInfo.getNickName());
                    findChildCommentItemRspVO.setAvatar(userInfo.getAvatar());
                }
            }
            if (CollUtil.isNotEmpty(contentMap)) {
                String content = contentMap.get(commentDO.getContentUuid());
                findChildCommentItemRspVO.setContent(content);
            }

            // 设置replyUserInfo
            Long replyUserId = commentDO.getReplyUserId();
            Long parentId = commentDO.getParentId();
            Long replyCommentId = commentDO.getReplyCommentId();
            if (Objects.nonNull(replyCommentId) && !Objects.equals(replyUserId, parentId)) {
                FindUserByIdRspDTO replyUserInfo = userMap.get(replyUserId);
                if (Objects.nonNull(replyUserInfo)) {
                    findChildCommentItemRspVO.setReplyUserName(replyUserInfo.getNickName());
                    findChildCommentItemRspVO.setReplyUserId(replyUserId);
                }
            }

            findChildCommentItemRspVOList.add(findChildCommentItemRspVO);
        }

        threadPoolTaskExecutor.execute(() -> {
            Map<String, String> dataMap = new HashMap<>();
            for (FindChildCommentItemRspVO findChildCommentItemRspVO: findChildCommentItemRspVOList) {
                String key = RedisKeyConstants.buildCommentDetailKey(findChildCommentItemRspVO.getCommentId());
                dataMap.put(key, JsonUtils.toJsonString(findChildCommentItemRspVO));
            }

            batchAddComment2Redis(dataMap);
        });
    }

    private void batchAddComment2Redis(Map<String, String> dataMap) {
        redisTemplate.executePipelined((RedisCallback<?>) (connection) -> {
            dataMap.forEach((key, value) -> {
                int randomExpire = 60*60 + RandomUtil.randomInt(4 * 60 * 60);
                connection.setEx(redisTemplate.getStringSerializer().serialize(key),
                        randomExpire,
                        redisTemplate.getStringSerializer().serialize(value));
            });
            return null;
        });
    }

    private void syncChildComment2Redis (String childCommentKey, Long parentCommentId) {
        // 查看前十页数据
        List<CommentDO> childCommentList = commentDOMapper.selectChildCommentsByParentIdAndLimit(parentCommentId, 6*10);
        if (CollUtil.isNotEmpty(childCommentList)) {
            redisTemplate.executePipelined(new SessionCallback<>() {
                @Override
                public Object execute (RedisOperations operations) {
                    for (CommentDO commentDO: childCommentList) {
                        Long commentId = commentDO.getId();
                        long timestamp = DateUtils.localDateTime2Timestamp(commentDO.getCreateTime());
                        operations.opsForZSet().add(childCommentKey, commentId, timestamp);
                    }

                    int randomExpiryTime = 60*60 + RandomUtil.randomInt(4 * 60 * 60);
                    operations.expire(childCommentKey, randomExpiryTime, TimeUnit.SECONDS);
                    return null;
                }
            });
        }
    }

    private void syncCommentCount2Redis (String commentCountKey, Long dbCount) {
        redisTemplate.executePipelined(new SessionCallback<>() {
            @Override
            public Object execute (RedisOperations operations) {
                operations.opsForHash()
                        .put(commentCountKey, RedisKeyConstants.FIELD_CHILD_COMMENT_TOTAL, dbCount);

                // 随机过期时间 (保底1小时 + 随机时间)，单位：秒
                long expireTime = 60*60 + RandomUtil.randomInt(4*60*60);
                operations.expire(commentCountKey, expireTime, TimeUnit.SECONDS);
                return null;
            }
        });
    }

    private static void setUserInfo (FindCommentItemRspVO findCommentItemRspVO, Map<Long, FindUserByIdRspDTO> userMap) {
        Long userId = findCommentItemRspVO.getUserId();
        if (Objects.nonNull(userId) && userMap.containsKey(userId)) {
            FindUserByIdRspDTO userInfo = userMap.get(userId);
            findCommentItemRspVO.setAvatar(userInfo.getAvatar());
            findCommentItemRspVO.setNickname(userInfo.getNickName());
        }
    }

    private static void setCommentContent (FindCommentItemRspVO findCommentItemRspVO, Map<String, FindCommentContentRspDTO> commentContentMap, CommentDO commentDO) {
        String contentId = commentDO.getContentUuid();
        if (! commentDO.getIsContentEmpty() && commentContentMap.containsKey(contentId)) {
            FindCommentContentRspDTO commentContent = commentContentMap.get(contentId);
            findCommentItemRspVO.setContent(commentContent.getContent());
        }
    }

    private void syncNoteCommentTotal2Redis (String noteCommentTotalKey, Long dbCount) {
        redisTemplate.executePipelined(new SessionCallback<>() {
            @Override
            public Object execute (RedisOperations operations) {
                // 同步 hash 数据
                operations.opsForHash()
                        .put(noteCommentTotalKey, RedisKeyConstants.FIELD_COMMENT_TOTAL, dbCount);

                // 随机过期时间 (保底1小时 + 随机时间)，单位：秒
                long expireTime = 60 * 60 + RandomUtil.randomInt(4 * 60 * 60);
                operations.expire(noteCommentTotalKey, expireTime, TimeUnit.SECONDS);
                return null;
            }
        });
    }

    private void syncHeatComments2Redis (String key, Long noteId) {
        List<CommentDO> commentDOS = commentDOMapper.selectHeatComments(noteId);
        if (CollUtil.isNotEmpty(commentDOS)) {
            // 使用 Redis Pipeline 提升写入性能
            redisTemplate.executePipelined((RedisCallback<Object>) connection -> {
                ZSetOperations<String, Object> zSetOps = redisTemplate.opsForZSet();

                // 遍历评论数据并批量写入 ZSet
                for (CommentDO commentDO : commentDOS) {
                    Long commentId = commentDO.getId();
                    Double commentHeat = commentDO.getHeat();
                    zSetOps.add(key, commentId, commentHeat);
                }

                // 设置随机过期时间，单位：秒
                int randomExpiryTime = RandomUtil.randomInt(5 * 60 * 60); // 5小时以内
                redisTemplate.expire(key, randomExpiryTime, TimeUnit.SECONDS);
                return null; // 无返回值
            });
        }
    }

    private void syncCommentDetail2LocalCache(List<FindCommentItemRspVO> commentRspVOS) {
        // 开启一个异步线程
        threadPoolTaskExecutor.execute(() -> {
            // 构建缓存所需的键值
            Map<Long, String> localCacheData = Maps.newHashMap();
            commentRspVOS.forEach(commentRspVO -> {
                Long commentId = commentRspVO.getCommentId();
                localCacheData.put(commentId, JsonUtils.toJsonString(commentRspVO));
            });

            // 批量写入本地缓存
            LOCAL_CACHE.putAll(localCacheData);
        });
    }

    private void getCommentDataAndSync2Redis(List<CommentDO> oneLevelCommentDOList, List<FindCommentItemRspVO> findCommentItemRspVOList, Long noteId) {
        List<Long> twoLevelCommentIds = oneLevelCommentDOList.stream()
                .map(CommentDO::getFirstReplyCommentId)
                .filter(firstReplyCommentId -> firstReplyCommentId != 0)
                .toList();

        List<CommentDO> twoLevelCommentDOList = new ArrayList<>();

        if (CollUtil.isNotEmpty(twoLevelCommentIds)) {
            twoLevelCommentDOList = commentDOMapper.selectTwoLevelCommentByIds(twoLevelCommentIds);
        }

        Map<Long, CommentDO> twoLevelCommentDOMap = twoLevelCommentDOList.stream()
                .collect(Collectors.toMap(CommentDO::getId, commentDO -> commentDO));

        // 将一二级评论合并，方便批量查询
        List<CommentDO> commentDOList = new ArrayList<>();
        commentDOList.addAll(oneLevelCommentDOList);
        commentDOList.addAll(twoLevelCommentDOList);

        // 获取笔记查询参数
        List<FindCommentContentReqDTO> findCommentContentReqDTOList = new ArrayList<>();
        List<Long> userIds = new ArrayList<>();

        for (CommentDO commentDO : commentDOList) {
            userIds.add(commentDO.getUserId());
            if (!commentDO.getIsContentEmpty()) {
                findCommentContentReqDTOList.add(FindCommentContentReqDTO.builder()
                        .yearMonth(commentDO.getCreateTime().format(DateConstants.DATE_FORMAT_Y_M))
                        .contentId(commentDO.getContentUuid())
                        .build()
                );
            }
        }

        List<FindCommentContentRspDTO> findCommentContentRspDTOList = keyValueRpcService.batchFindCommentContent(noteId, findCommentContentReqDTOList);
        List<FindUserByIdRspDTO> findUserByIdRspDTOList = userRpcService.findByIds(userIds);

        // 构造 contentId -> FindCommentContentRspDTO
        Map<String, FindCommentContentRspDTO> noteIdAndCommentContentMap = null;
        if (CollUtil.isNotEmpty(findCommentContentRspDTOList)) {
            noteIdAndCommentContentMap = findCommentContentRspDTOList.stream()
                    .collect(Collectors.toMap(FindCommentContentRspDTO::getContentId, findCommentContentRspDTO -> findCommentContentRspDTO));
        }

        // 构造 userId -> FindUserByIdRspDTO
        Map<Long, FindUserByIdRspDTO> userIdAndUserInfoMap = null;
        if (CollUtil.isNotEmpty(findUserByIdRspDTOList)) {
            userIdAndUserInfoMap = findUserByIdRspDTOList.stream()
                    .collect(Collectors.toMap(FindUserByIdRspDTO::getId, findUserByIdRspDTO -> findUserByIdRspDTO));
        }

        // List<FindCommentItemRspVO> findCommentItemRspVOList = new ArrayList<>();
        // 设置一级评论
        for (CommentDO commentDO : oneLevelCommentDOList) {
            FindCommentItemRspVO findCommentItemRspVO = FindCommentItemRspVO.builder()
                    .commentId(commentDO.getId())
                    .userId(commentDO.getUserId())
                    .imageUrl(commentDO.getImageUrl())
                    .createTime(DateUtils.formatRelativeTime(commentDO.getCreateTime()))
                    .likeTotal(commentDO.getLikeTotal())
                    .childCommentTotal(commentDO.getChildCommentTotal())
                    .heat(commentDO.getHeat())
                    .build();

            setUserInfo(findCommentItemRspVO, userIdAndUserInfoMap);
            setCommentContent(findCommentItemRspVO, noteIdAndCommentContentMap, commentDO);

            // 设置二级评论
            Long firstReplyCommentId = commentDO.getFirstReplyCommentId();
            FindCommentItemRspVO findCommentItemRspVO1 = null;
            if (Objects.nonNull(firstReplyCommentId) && twoLevelCommentDOMap.containsKey(firstReplyCommentId)) {
                CommentDO firstReplyCommentDO = twoLevelCommentDOMap.get(firstReplyCommentId);
                findCommentItemRspVO1 = FindCommentItemRspVO.builder()
                        .commentId(firstReplyCommentDO.getId())
                        .userId(firstReplyCommentDO.getUserId())
                        .imageUrl(firstReplyCommentDO.getImageUrl())
                        .createTime(DateUtils.formatRelativeTime(firstReplyCommentDO.getCreateTime()))
                        .likeTotal(firstReplyCommentDO.getLikeTotal())
                        .heat(firstReplyCommentDO.getHeat())
                        .build();

                setUserInfo(findCommentItemRspVO1, userIdAndUserInfoMap);
                setCommentContent(findCommentItemRspVO1, noteIdAndCommentContentMap, firstReplyCommentDO);
            }

            findCommentItemRspVO.setFirstReplyComment(findCommentItemRspVO1);
            findCommentItemRspVOList.add(findCommentItemRspVO);
        }

        threadPoolTaskExecutor.execute(() -> {
            // 构造 commentId -> FindCommentItemRspVO 哈希表
            Map<String, String> dataMap = new HashMap<>();
            for (FindCommentItemRspVO findCommentItemRspVO : findCommentItemRspVOList) {
                Long commentId = findCommentItemRspVO.getCommentId();
                String commentDetailKey = RedisKeyConstants.buildCommentDetailKey(commentId);
                dataMap.put(commentDetailKey, JsonUtils.toJsonString(findCommentItemRspVO));
            }

            batchAddComment2Redis(dataMap);
        });
    }

    private void setCommentCountData(List<FindCommentItemRspVO> commentRspVOS,
                                     List<Long> expiredCommentIds) {
        // 准备从评论 Hash 中查询计数 (子评论总数、被点赞数)
        // 缓存中存在的评论 ID
        List<Long> notExpiredCommentIds = Lists.newArrayList();

        // 遍历从缓存中解析出的 VO 集合，提取一级、二级评论 ID
        commentRspVOS.forEach(commentRspVO -> {
            Long oneLevelCommentId = commentRspVO.getCommentId();
            notExpiredCommentIds.add(oneLevelCommentId);
            FindCommentItemRspVO firstCommentVO = commentRspVO.getFirstReplyComment();
            if (Objects.nonNull(firstCommentVO)) {
                notExpiredCommentIds.add(firstCommentVO.getCommentId());
            }
        });

        // 构建需要查询的 Hash Key 集合
        List<String> commentCountKeys = notExpiredCommentIds.stream()
                .map(RedisKeyConstants::buildCountCommentKey).toList();

        // 使用 RedisTemplate 执行管道批量操作
        List<Object> results = redisTemplate.executePipelined(new SessionCallback<>() {
            @Override
            public Object execute(RedisOperations operations) {
                // 遍历需要查询的评论计数的 Hash 键集合
                commentCountKeys.forEach(key ->
                        // 在管道中执行 Redis 的 hash.entries 操作
                        // 此操作会获取指定 Hash 键中所有的字段和值
                        operations.opsForHash().entries(key));
                return null;
            }
        });

        // 评论 ID - 计数数据字典
        Map<Long, Map<Object, Object>> commentIdAndCountMap = getCommentCountDataAndSync2RedisHash(notExpiredCommentIds);

        // 遍历 VO, 设置对应评论的二级评论数、点赞数
        for (FindCommentItemRspVO commentRspVO : commentRspVOS) {
            // 评论 ID
            Long commentId = commentRspVO.getCommentId();

            // 若当前这条评论是从数据库中查询出来的, 则无需设置二级评论数、点赞数，以数据库查询出来的为主
            if (CollUtil.isNotEmpty(expiredCommentIds)
                    && expiredCommentIds.contains(commentId)) {
                continue;
            }

            // 设置一级评论的子评论总数、点赞数
            Map<Object, Object> hash = commentIdAndCountMap.get(commentId);
            if (CollUtil.isNotEmpty(hash)) {
                Object childCommentTotalObj = hash.get(RedisKeyConstants.FIELD_CHILD_COMMENT_TOTAL);
                Long childCommentTotal = Objects.isNull(childCommentTotalObj) ? 0 : Long.parseLong(childCommentTotalObj.toString());
                Object likeTotalObj = hash.get(RedisKeyConstants.FIELD_LIKE_TOTAL);
                Long likeTotal = Objects.isNull(likeTotalObj) ? 0 : Long.parseLong(likeTotalObj.toString());
                commentRspVO.setChildCommentTotal(childCommentTotal);
                commentRspVO.setLikeTotal(likeTotal);
                // 最初回复的二级评论
                FindCommentItemRspVO firstCommentVO = commentRspVO.getFirstReplyComment();
                if (Objects.nonNull(firstCommentVO)) {
                    Long firstCommentId = firstCommentVO.getCommentId();
                    Map<Object, Object> firstCommentHash = commentIdAndCountMap.get(firstCommentId);
                    if (CollUtil.isNotEmpty(firstCommentHash)) {
                        Long firstCommentLikeTotal = Long.valueOf(firstCommentHash.get(RedisKeyConstants.FIELD_LIKE_TOTAL).toString());
                        firstCommentVO.setLikeTotal(firstCommentLikeTotal);
                    }
                }
            }
        }
    }

    private void setChildCommentCountData(List<FindChildCommentItemRspVO> commentRspVOS,
                                          List<Long> expiredCommentIds) {
        // 准备从评论 Hash 中查询计数 (被点赞数)
        // 缓存中存在的子评论 ID
        List<Long> notExpiredCommentIds = Lists.newArrayList();

        // 遍历从缓存中解析出的 VO 集合，提取二级评论 ID
        commentRspVOS.forEach(commentRspVO -> {
            Long childCommentId = commentRspVO.getCommentId();
            notExpiredCommentIds.add(childCommentId);
        });

        // 从 Redis 中查询评论计数 Hash 数据
        Map<Long, Map<Object, Object>> commentIdAndCountMap = getCommentCountDataAndSync2RedisHash(notExpiredCommentIds);

        // 遍历 VO, 设置对应子评论的点赞数
        for (FindChildCommentItemRspVO commentRspVO : commentRspVOS) {
            // 评论 ID
            Long commentId = commentRspVO.getCommentId();

            // 若当前这条评论是从数据库中查询出来的, 则无需设置点赞数，以数据库查询出来的为主
            if (CollUtil.isNotEmpty(expiredCommentIds)
                    && expiredCommentIds.contains(commentId)) {
                continue;
            }

            // 设置子评论的点赞数
            Map<Object, Object> hash = commentIdAndCountMap.get(commentId);
            if (CollUtil.isNotEmpty(hash)) {
                Long likeTotal = Long.valueOf(hash.get(RedisKeyConstants.FIELD_LIKE_TOTAL).toString());
                commentRspVO.setLikeTotal(likeTotal);
            }
        }
    }

    /**
     * 获取评论计数数据，并同步到 Redis 中
     * @param notExpiredCommentIds
     * @return
     */
    private Map<Long, Map<Object, Object>> getCommentCountDataAndSync2RedisHash(List<Long> notExpiredCommentIds) {
        // 已失效的 Hash 评论 ID
        List<Long> expiredCountCommentIds = Lists.newArrayList();
        // 构建需要查询的 Hash Key 集合
        List<String> commentCountKeys = notExpiredCommentIds.stream()
                .map(RedisKeyConstants::buildCountCommentKey).toList();

        // 使用 RedisTemplate 执行管道批量操作
        List<Object> results = redisTemplate.executePipelined(new SessionCallback<>() {
            @Override
            public Object execute(RedisOperations operations) {
                // 遍历需要查询的评论计数的 Hash 键集合
                commentCountKeys.forEach(key ->
                        // 在管道中执行 Redis 的 hash.entries 操作
                        // 此操作会获取指定 Hash 键中所有的字段和值
                        operations.opsForHash().entries(key));
                return null;
            }
        });

        // 评论 ID - 计数数据字典
        Map<Long, Map<Object, Object>> commentIdAndCountMap = Maps.newHashMap();
        // 遍历未过期的评论 ID 集合
        for (int i = 0; i < notExpiredCommentIds.size(); i++) {
            // 当前评论 ID
            Long currCommentId = Long.valueOf(notExpiredCommentIds.get(i).toString());
            // 从缓存查询结果中，获取对应 Hash
            Map<Object, Object> hash = (Map<Object, Object>) results.get(i);
            // 若 Hash 结果为空，说明缓存中不存在，添加到 expiredCountCommentIds 中，保存一下
            if (CollUtil.isEmpty(hash)) {
                expiredCountCommentIds.add(currCommentId);
                continue;
            }
            // 若存在，则将数据添加到 commentIdAndCountMap 中，方便后续读取
            commentIdAndCountMap.put(currCommentId, hash);
        }

        // 若已过期的计数评论 ID 集合大于 0，说明部分计数数据不在 Redis 缓存中
        // 需要查询数据库，并将这部分的评论计数 Hash 同步到 Redis 中
        if (CollUtil.size(expiredCountCommentIds) > 0) {
            // 查询数据库
            List<CommentDO> commentDOS = commentDOMapper.selectCommentCountByIds(expiredCountCommentIds);

            commentDOS.forEach(commentDO -> {
                Integer level = commentDO.getLevel();
                Map<Object, Object> map = Maps.newHashMap();
                map.put(RedisKeyConstants.FIELD_LIKE_TOTAL, commentDO.getLikeTotal());
                // 只有一级评论需要统计子评论总数
                if (Objects.equals(level, CommentLevelEnum.ONE.getCode())) {
                    map.put(RedisKeyConstants.FIELD_CHILD_COMMENT_TOTAL, commentDO.getChildCommentTotal());
                }
                // 统一添加到 commentIdAndCountMap 字典中，方便后续查询
                commentIdAndCountMap.put(commentDO.getId(), map);
            });

            // 异步同步到 Redis 中
            threadPoolTaskExecutor.execute(() -> {
                redisTemplate.executePipelined(new SessionCallback<>() {
                    @Override
                    public Object execute(RedisOperations operations) {
                        commentDOS.forEach(commentDO -> {
                            // 构建 Hash Key
                            String key = RedisKeyConstants.buildCountCommentKey(commentDO.getId());
                            // 评论级别
                            Integer level = commentDO.getLevel();
                            // 设置 Field 数据
                            Map<String, Long> fieldsMap = Objects.equals(level, CommentLevelEnum.ONE.getCode()) ?
                                    Map.of(RedisKeyConstants.FIELD_CHILD_COMMENT_TOTAL, commentDO.getChildCommentTotal(),
                                            RedisKeyConstants.FIELD_LIKE_TOTAL, commentDO.getLikeTotal()) : Map.of(RedisKeyConstants.FIELD_LIKE_TOTAL, commentDO.getLikeTotal());
                            // 添加 Hash 数据
                            operations.opsForHash().putAll(key, fieldsMap);

                            // 设置随机过期时间 (5小时以内)
                            long expireTime = 60*60 + RandomUtil.randomInt(4 * 60 * 60);
                            operations.expire(key, expireTime, TimeUnit.SECONDS);
                        });
                        return null;
                    }
                });
            });
        }
        return commentIdAndCountMap;
    }
}
