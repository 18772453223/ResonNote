package com.quanxiaoha.xiaohashu.note.biz.service.impl;

import cn.hutool.core.collection.CollUtil;
import cn.hutool.core.util.RandomUtil;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.quanxiaoha.framework.biz.context.holder.LoginUserContextHolder;
import com.quanxiaoha.framework.common.response.PageResponse;
import com.quanxiaoha.framework.common.util.DateUtils;
import com.quanxiaoha.framework.common.util.JsonUtils;
import com.quanxiaoha.framework.common.util.RedisLuaScriptUtils;
import com.quanxiaoha.xiaohashu.count.dto.FindNoteCountsByIdRspDTO;
import com.quanxiaoha.xiaohashu.note.biz.convert.NoteConvert;
import com.quanxiaoha.xiaohashu.note.biz.domain.dataobject.NoteCollectionDO;
import com.quanxiaoha.xiaohashu.note.biz.domain.mapper.NoteCollectionDOMapper;
import com.quanxiaoha.xiaohashu.note.biz.domain.dataobject.NoteLikeDO;
import com.quanxiaoha.xiaohashu.note.biz.domain.mapper.NoteLikeDOMapper;
import com.quanxiaoha.xiaohashu.note.biz.constant.MQConstants;
import com.quanxiaoha.xiaohashu.note.biz.constant.RedisKeyConstants;
import com.quanxiaoha.xiaohashu.note.biz.domain.dataobject.NoteDO;
import com.quanxiaoha.xiaohashu.note.biz.domain.mapper.NoteDOMapper;
import com.quanxiaoha.xiaohashu.note.biz.domain.mapper.TopicDOMapper;
import com.quanxiaoha.xiaohashu.note.biz.enums.*;
import com.quanxiaoha.xiaohashu.note.biz.model.dto.CollectUncollectNoteMqDTO;
import com.quanxiaoha.xiaohashu.note.biz.model.dto.LikeUnlikeNoteMqDTO;
import com.quanxiaoha.xiaohashu.note.biz.model.dto.NoteOperateMqDTO;
import com.quanxiaoha.xiaohashu.note.biz.model.dto.PublishNoteDTO;
import com.quanxiaoha.xiaohashu.note.biz.model.vo.*;
import com.quanxiaoha.xiaohashu.note.biz.rpc.CountRpcService;
import com.quanxiaoha.xiaohashu.note.biz.rpc.DistributedIdGeneratorRpcService;
import com.quanxiaoha.xiaohashu.note.biz.rpc.KeyValueRpcService;
import com.quanxiaoha.xiaohashu.note.biz.rpc.UserRpcService;
import com.quanxiaoha.xiaohashu.user.dto.resp.FindUserByIdRspDTO;
import jakarta.annotation.Resource;
import lombok.SneakyThrows;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import com.google.common.base.Preconditions;
import com.quanxiaoha.framework.common.exception.BizException;
import com.quanxiaoha.framework.common.response.Response;
import com.quanxiaoha.xiaohashu.note.biz.service.NoteService;
import org.apache.rocketmq.client.producer.SendCallback;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.client.producer.TransactionSendResult;
import org.apache.rocketmq.spring.core.RocketMQTemplate;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.messaging.Message;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDateTime;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

@Service
@Slf4j
public class NoteServiceImpl implements NoteService {
    @Resource
    private DistributedIdGeneratorRpcService distributedIdGeneratorRpcService;

    @Resource
    private KeyValueRpcService keyValueRpcService;

    @Resource
    private TopicDOMapper topicDOMapper;

    @Resource
    private NoteDOMapper noteDOMapper;

    @Resource(name = "dythreadExecutor")
    private ThreadPoolExecutor threadPoolTaskExecutor;

    @Resource
    private UserRpcService userRpcService;

    @Resource
    private RedisTemplate<String, Object> redisTemplate;

    @Resource
    private RocketMQTemplate rocketMQTemplate;

    @Resource
    private NoteLikeDOMapper noteLikeDOMapper;

    @Resource
    private NoteCollectionDOMapper noteCollectionDOMapper;

    @Resource
    private CountRpcService countRpcService;

    private static final Cache<Long, String> LOCAL_CACHE = Caffeine.newBuilder()
            .initialCapacity(10000) // 设置初始容量为 10000 个条目
            .maximumSize(10000) // 设置缓存的最大容量为 10000 个条目
            .expireAfterWrite(1, TimeUnit.HOURS) // 设置缓存条目在写入后 1 小时过期
            .build();

    private void checkNoteVisible (Long creatorId, Long curUserId, Integer visible) {
        if (!Objects.equals(creatorId, curUserId) && Objects.equals(visible, NoteVisibleEnum.PRIVATE.getCode())) {
            throw new BizException(ResponseCodeEnum.NOTE_PRIVATE);
        }
    }

    private void checkNoteRspVOVisible (Long curUserId, FindNoteDetailRspVO findNoteDetailRspVO) {
        if (Objects.nonNull(findNoteDetailRspVO)) {
            checkNoteVisible(findNoteDetailRspVO.getCreatorId(), curUserId, findNoteDetailRspVO.getVisible());
        }
    }

    public void deleteNoteLocalCache(Long noteId) {
        LOCAL_CACHE.invalidate(noteId);
    }

    @Override
    public Response<?> publishNote (PublishNoteReqVO publishNoteReqVO) {
        // 判断笔记类型
        Integer type = publishNoteReqVO.getType();
        NoteTypeEnum noteTypeEnum = NoteTypeEnum.valueOf(type);
        if (noteTypeEnum == null) {
            throw new BizException(ResponseCodeEnum.NOTE_TYPE_ERROR);
        }

        String imgUris = null;
        String videoUri = null;

        switch (noteTypeEnum) {
            case IMAGE_TEXT:
                List<String> uris = publishNoteReqVO.getImgUris();
                Preconditions.checkArgument(CollUtil.isNotEmpty(uris), "图片不能为空");
                Preconditions.checkArgument(uris.size() <= 8, "图片不能超过8张");
                imgUris = StringUtils.join(uris, ",");
                break;
            case VIDEO:
                videoUri = publishNoteReqVO.getVideoUri();
                Preconditions.checkArgument(!StringUtils.isBlank(videoUri), "视频不能为空");
                break;
            default:
                break;
        }

        // 分布式id生成
        String snowflakeId = distributedIdGeneratorRpcService.getSnowflakeId();
        String contentUuid = UUID.randomUUID().toString();
        Boolean isContentEmpty = true;

        String content = publishNoteReqVO.getContent();
        if (StringUtils.isNotBlank(content)) {
            /*isContentEmpty = false;
            Boolean isSavedSuccess = keyValueRpcService.saveNoteContent(contentUuid, content);
            if (!isSavedSuccess) {
                throw new BizException(ResponseCodeEnum.NOTE_PUBLISH_FAIL);
            }*/
        }

        Long topicId = publishNoteReqVO.getTopicId();
        String topicName = null;
        if (Objects.nonNull(topicId)) {
            topicName = topicDOMapper.selectNameByPrimaryKey(topicId);
        }

        Long creatorId = LoginUserContextHolder.getUserId();
        log.info("==> 笔记发布，创作者ID:{}", creatorId);

        NoteDO noteDO = NoteDO.builder()
                .id(Long.valueOf(snowflakeId))
                .isContentEmpty(isContentEmpty)
                .creatorId(creatorId)
                .imgUris(imgUris)
                .title(publishNoteReqVO.getTitle())
                .topicId(publishNoteReqVO.getTopicId())
                .topicName(topicName)
                .type(type)
                .visible(NoteVisibleEnum.PUBLIC.getCode())
                .createTime(LocalDateTime.now())
                .updateTime(LocalDateTime.now())
                .status(NoteStatusEnum.NORMAL.getCode())
                .isTop(Boolean.FALSE)
                .videoUri(videoUri)
                .contentUuid(contentUuid)
                .build();

        if (StringUtils.isBlank(content)) {
            processPublishContentEmptyNote(creatorId, noteDO, snowflakeId);
            return Response.success();
        }

        PublishNoteDTO publishNoteDTO = NoteConvert.INSTANCE.convertDO2DTO(noteDO);
        Message<String> message = MessageBuilder.withPayload(JsonUtils.toJsonString(noteDO))
                .build();

        TransactionSendResult transactionSendResult = rocketMQTemplate.sendMessageInTransaction(MQConstants.TOPIC_PUBLISH_NOTE_TRANSACTION, message, null);

        log.info("## 事务消息发送结果: {}", transactionSendResult.getLocalTransactionState());
        return Response.success();
    }

    private void processPublishContentEmptyNote (Long creatorId, NoteDO noteDO, String snowflakeId) {
        // cacheaside，注意 todo：需要考虑大V情况，大V可能短时间有非常多的查询主页请求，如果删除redis，容易导致缓存击穿，应考虑修改缓存
        String publishNoteListKey = RedisKeyConstants.buildPublishedNoteListKey(creatorId);
        redisTemplate.delete(publishNoteListKey);

        noteDOMapper.insert(noteDO);

        sendDelayDeletePublishedNoteListRedisCacheMq(creatorId);
        NoteOperateMqDTO noteOperateMqDTO = NoteOperateMqDTO.builder()
                .creatorId(creatorId)
                .noteId(Long.valueOf(snowflakeId))
                .type(NoteOperateEnum.PUBLISH.getCode()) // 发布笔记
                .build();

        // 构建消息对象，并将 DTO 转成 Json 字符串设置到消息体中
        Message<String> message = MessageBuilder.withPayload(JsonUtils.toJsonString(noteOperateMqDTO))
                .build();

        // 通过冒号连接, 可让 MQ 发送给主题 Topic 时，携带上标签 Tag, 发到计数服务
        String destination = MQConstants.TOPIC_NOTE_OPERATE + ":" + MQConstants.TAG_NOTE_PUBLISH;

        // 异步发送 MQ 消息，提升接口响应速度
        rocketMQTemplate.asyncSend(destination, message, new SendCallback() {
            @Override
            public void onSuccess(SendResult sendResult) {
                log.info("==> 【笔记发布】MQ 发送成功，SendResult: {}", sendResult);
            }

            @Override
            public void onException(Throwable throwable) {
                log.error("==> 【笔记发布】MQ 发送异常: ", throwable);
            }
        });
    }


    private void sendDelayDeletePublishedNoteListRedisCacheMq (Long userId) {
        Message<String> message = MessageBuilder.withPayload(userId.toString()).build();
        rocketMQTemplate.asyncSend(MQConstants.TOPIC_DELAY_DELETE_PUBLISHED_NOTE_LIST_REDIS_CACHE, message, new SendCallback() {
            @Override
            public void onSuccess (SendResult sendResult) {
                log.info("==>延迟删除用户已发布笔记列表缓存成功");
            }

            @Override
            public void onException (Throwable throwable) {
                log.error("==>延迟删除用户已发布笔记列表缓存失败");
            }
        },
                3000,
                1);
    }

    @Override
    @SneakyThrows
    public Response<FindNoteDetailRspVO> getNoteDetail (FindNoteDetailReqVO findNoteDetailReqVO) {
        Long noteId = findNoteDetailReqVO.getId();
        Long curUserId = LoginUserContextHolder.getUserId();
        // 从本地缓存获取
        String findNoteDetailRspVOLocalCacheStr = LOCAL_CACHE.getIfPresent(noteId);
        if (StringUtils.isNotBlank(findNoteDetailRspVOLocalCacheStr)) {
            log.info("==> 本地缓存获取成功");
            FindNoteDetailRspVO findNoteDetailRspVO = JsonUtils.parseObject(findNoteDetailRspVOLocalCacheStr, FindNoteDetailRspVO.class);
            checkNoteRspVOVisible(curUserId, findNoteDetailRspVO);
            return Response.success(findNoteDetailRspVO);
        }
        // 从redis获取
        String noteDetailKey = RedisKeyConstants.buildNoteDetailKey(noteId);
        String noteDetailValue = (String) redisTemplate.opsForValue().get(noteDetailKey);

        if (StringUtils.isNotBlank(noteDetailValue)) {
            log.info("==> redis缓存获取成功");
            FindNoteDetailRspVO findNoteDetailRspVO = JsonUtils.parseObject(noteDetailValue, FindNoteDetailRspVO.class);
            checkNoteRspVOVisible(curUserId, findNoteDetailRspVO);
            // 异步写入本地缓存
            threadPoolTaskExecutor.submit(() -> {
                LOCAL_CACHE.put(noteId, Objects.nonNull(findNoteDetailRspVO)? JsonUtils.toJsonString(findNoteDetailRspVO) : "null");
            });
            return Response.success(findNoteDetailRspVO);
        }

        // 从数据库获取
        NoteDO noteDO = noteDOMapper.selectByPrimaryKey(noteId);
        if (Objects.isNull(noteDO)) {
            throw new BizException(ResponseCodeEnum.NOTE_NOT_FOUND);
        }

        checkNoteVisible(noteDO.getCreatorId(), curUserId, noteDO.getVisible());

        Boolean isContentEmpty = noteDO.getIsContentEmpty();
        // 调用KeyValueRpc获取笔记内容
        CompletableFuture<String> noteContentFuture = CompletableFuture.completedFuture(null);
        String content = null;
        String contentId = noteDO.getContentUuid();
        if (Objects.equals(isContentEmpty, Boolean.FALSE)) {
            noteContentFuture = CompletableFuture.supplyAsync(() -> keyValueRpcService.getNoteContent(contentId), threadPoolTaskExecutor);
        }

        // 异步获取用户信息
        CompletableFuture<FindUserByIdRspDTO> findUserFuture = CompletableFuture.supplyAsync(() -> userRpcService.findUserById(noteDO.getCreatorId()), threadPoolTaskExecutor);

        // lambda表达式只能获取外部final或effectively final变量，noteContentFuture进行二次赋值，所以不行
        CompletableFuture<String> noteContentFinalFuture = noteContentFuture;
        CompletableFuture<FindNoteDetailRspVO> resultFuture = CompletableFuture.allOf(noteContentFinalFuture, findUserFuture)
                .thenApply(s -> {
                    // 获取结果
                    String finalContent = noteContentFinalFuture.join();
                    FindUserByIdRspDTO findUserByIdRspDTO = findUserFuture.join();
                    // 获取笔记类型
                    Integer type = noteDO.getType();

                    List<String> imageUris = null;
                    String imgUris = noteDO.getImgUris();
                    if (Objects.equals(type, NoteTypeEnum.IMAGE_TEXT.getCode()) && StringUtils.isNotBlank(imgUris)) {
                    /*imageUris = Arrays.stream(imgUris.split(","))
                    .map(String::trim)
                    .filter(imgUri -> !imgUri.isEmpty())
                    .collect(Collectors.toList());*/
                        imageUris = List.of(imgUris.split(","));
                    }

                    FindNoteDetailRspVO findNoteDetailRspVO = FindNoteDetailRspVO.builder()
                            .id(noteDO.getId())
                            .type(type)
                            .title(noteDO.getTitle())
                            .content(finalContent)
                            .imgUris(imageUris)
                            .topicId(noteDO.getTopicId())
                            .topicName(noteDO.getTopicName())
                            .creatorId(noteDO.getCreatorId())
                            .creatorName(findUserByIdRspDTO.getNickName())
                            .avatar(findUserByIdRspDTO.getAvatar())
                            .videoUri(noteDO.getVideoUri())
                            .updateTime(noteDO.getUpdateTime())
                            .visible(noteDO.getVisible())
                            .build();

                    return findNoteDetailRspVO;
                });


        FindNoteDetailRspVO findNoteDetailRspVO = resultFuture.get();

        // 异步写入redis缓存
        threadPoolTaskExecutor.submit(() -> {
            long expireSeconds = 60 + RandomUtil.randomInt(60);
            redisTemplate.opsForValue().set(noteDetailKey, JsonUtils.toJsonString(findNoteDetailRspVO), expireSeconds, TimeUnit.SECONDS);
        });
        return Response.success(findNoteDetailRspVO);
    }

    // TODO: 删除顺序可以优化
    @Override
    @Transactional(rollbackFor = Exception.class)
    public Response<?> updateNote (UpdateNoteReqVO updateNoteReqVO) {
        Long noteId = updateNoteReqVO.getId();
        Integer type = updateNoteReqVO.getType();

        NoteTypeEnum noteTypeEnum = NoteTypeEnum.valueOf(type);
        if (!NoteTypeEnum.isValid(type)) {
            throw new BizException(ResponseCodeEnum.NOTE_TYPE_ERROR);
        }

        String imgUriStr = null;
        String videoUriStr = null;

        List<String> imgUris = updateNoteReqVO.getImgUris();

        switch (noteTypeEnum) {
            case IMAGE_TEXT:
                imgUriStr = StringUtils.join(imgUris, ",");
                Preconditions.checkArgument(CollUtil.isNotEmpty(imgUris), "图片不能为空");
                Preconditions.checkArgument(CollUtil.size(imgUris) <= 8, "图片不能超过8张");
                break;
            case VIDEO:
                videoUriStr = updateNoteReqVO.getVideoUri();
                Preconditions.checkArgument(StringUtils.isNotBlank(videoUriStr), "视频不能为空");
                break;
            default:
                break;
        }

        NoteDO noteDO1 = noteDOMapper.selectByPrimaryKey(noteId);
        if (Objects.isNull(noteDO1)) {
            throw new BizException(ResponseCodeEnum.NOTE_NOT_FOUND);
        }

        Long creatorId = noteDO1.getCreatorId();
        Long curUserId = LoginUserContextHolder.getUserId();

        if (!Objects.equals(creatorId, curUserId)) {
            throw new BizException(ResponseCodeEnum.NOTE_FAIL_OPERATE);
        }

        // 获取专题名称
        Long topicId = updateNoteReqVO.getTopicId();
        String topicName = null;
        if (Objects.nonNull(topicId)) {
            topicName = topicDOMapper.selectNameByPrimaryKey(topicId);
            if (StringUtils.isBlank(topicName)) {
                throw new BizException(ResponseCodeEnum.TOPIC_NOT_FOUND);
            }
        }

        NoteDO noteDO = NoteDO.builder()
                .id(noteId)
                .title(updateNoteReqVO.getTitle())
                .isContentEmpty(StringUtils.isBlank(updateNoteReqVO.getContent()))
                .topicId(topicId)
                .topicName(topicName)
                .type(type)
                .imgUris(imgUriStr)
                .videoUri(videoUriStr)
                .updateTime(LocalDateTime.now())
                .build();

        log.info("NoteDO:{}", noteDO);

        // cacheaside删缓存
        String noteDetailKey = RedisKeyConstants.buildNoteDetailKey(noteId);
        String notePublishedListKey = RedisKeyConstants.buildPublishedNoteListKey(curUserId);
        redisTemplate.delete(Arrays.asList(noteDetailKey, notePublishedListKey));

        noteDOMapper.updateByPrimaryKey(noteDO);

        String content = updateNoteReqVO.getContent();
        Boolean isUpdatedSuccess;
        // 获取笔记内容uuid
        String contentUuid = noteDO1.getContentUuid();
        if (StringUtils.isBlank(content)) {
            isUpdatedSuccess = keyValueRpcService.deleteNoteContent(contentUuid);
        } else {
            contentUuid = StringUtils.isBlank(contentUuid)? UUID.randomUUID().toString() : contentUuid;

            log.info("==> Is content empty? {}", StringUtils.isBlank(noteDO.getContentUuid()));
            isUpdatedSuccess = keyValueRpcService.saveNoteContent(contentUuid, content);
        }

        if (Objects.equals(isUpdatedSuccess, Boolean.FALSE)) {
            throw new BizException(ResponseCodeEnum.SYSTEM_ERROR);
        }

        noteDOMapper.updateByPrimaryKeySelective(noteDO1);

        List<Long> noteIdAndUserId = Arrays.asList(noteId, curUserId);
        syncDelayDeleteNoteDetailRedisCache(noteIdAndUserId);

        // LOCAL_CACHE.invalidate(noteId);
        rocketMQTemplate.syncSend(MQConstants.TOPIC_DELETE_NOTE_LOCAL_CACHE, noteId);

        return Response.success();
    }

    private void syncDelayDeleteNoteDetailRedisCache (List<Long> noteIdAndUserId) {
        Message<String> message = MessageBuilder.withPayload(JsonUtils.toJsonString(noteIdAndUserId))
                .build();
        rocketMQTemplate.asyncSend(MQConstants.TOPIC_DELAY_DELETE_NOTE_REDIS_CACHE, message, new SendCallback() {
            @Override
            public void onSuccess (SendResult sendResult) {
                log.info("==> Send delay delete note detail redis cache success");
            }

            @Override
            public void onException (Throwable throwable) {
                log.error("==> Send delay delete note detail redis cache error: ", throwable);
            }
        },
                3000,
                1);
    }

    @Override
    public Response<?> deleteNote (DeleteNoteReqVO deleteNoteReqVO) {
        Long noteId = deleteNoteReqVO.getNoteId();

        NoteDO noteDOt = noteDOMapper.selectByPrimaryKey(noteId);
        Long curUserId = LoginUserContextHolder.getUserId();

        if (!Objects.equals(noteDOt.getCreatorId(), curUserId)) {
            throw new BizException(ResponseCodeEnum.NOTE_FAIL_OPERATE);
        }

        NoteDO noteDO = NoteDO.builder()
                .id(noteId)
                .status(NoteStatusEnum.DELETED.getCode())
                .updateTime(LocalDateTime.now())
                .build();

        int count = noteDOMapper.updateByPrimaryKeySelective(noteDO);

        if (count == 0) {
            throw new BizException(ResponseCodeEnum.NOTE_NOT_FOUND);
        }

        String noteDetailKey = RedisKeyConstants.buildNoteDetailKey(noteId);
        redisTemplate.delete(noteDetailKey);

        rocketMQTemplate.syncSend(MQConstants.TOPIC_DELETE_NOTE_LOCAL_CACHE, noteId);

        NoteOperateMqDTO noteOperateMqDTO = NoteOperateMqDTO.builder()
                .creatorId(noteDOt.getCreatorId())
                .noteId(noteId)
                .type(NoteOperateEnum.DELETE.getCode()) // 删除笔记
                .build();

        // 构建消息对象，并将 DTO 转成 Json 字符串设置到消息体中
        Message<String> message = MessageBuilder.withPayload(JsonUtils.toJsonString(noteOperateMqDTO))
                .build();

        // 通过冒号连接, 可让 MQ 发送给主题 Topic 时，携带上标签 Tag
        String destination = MQConstants.TOPIC_NOTE_OPERATE + ":" + MQConstants.TAG_NOTE_DELETE;

        // 异步发送 MQ 消息，提升接口响应速度
        rocketMQTemplate.asyncSend(destination, message, new SendCallback() {
            @Override
            public void onSuccess(SendResult sendResult) {
                log.info("==> 【笔记删除】MQ 发送成功，SendResult: {}", sendResult);
            }

            @Override
            public void onException(Throwable throwable) {
                log.error("==> 【笔记删除】MQ 发送异常: ", throwable);
            }
        });


        return Response.success();
    }

    @Override
    public Response<?> visibleOnlyMe (UpdateNoteVisibleOnlyMeReqVO updateNoteVisibleOnlyMeReqVO) {
        Long noteId = updateNoteVisibleOnlyMeReqVO.getNoteId();

        NoteDO noteDOt = noteDOMapper.selectByPrimaryKey(noteId);
        Long curUserId = LoginUserContextHolder.getUserId();

        if (!Objects.equals(noteDOt.getCreatorId(), curUserId)) {
            throw new BizException(ResponseCodeEnum.NOTE_FAIL_OPERATE);
        }

        NoteDO noteDO = NoteDO.builder()
                .id(noteId)
                .visible(NoteVisibleEnum.PRIVATE.getCode())
                .updateTime(LocalDateTime.now())
                .build();

        int count = noteDOMapper.updateOnlyMeVisible(noteDO);

        if (count == 0) {
            throw new BizException(ResponseCodeEnum.NOTE_FAIL_ONLYME);
        }

        String noteDetailKey = RedisKeyConstants.buildNoteDetailKey(noteId);
        redisTemplate.delete(noteDetailKey);

        rocketMQTemplate.syncSend(MQConstants.TOPIC_DELETE_NOTE_LOCAL_CACHE, noteId);
        return Response.success();
    }

    @Override
    public Response<?> topNote (TopNoteReqVO topNoteReqVO) {
        Long noteId = topNoteReqVO.getNoteId();
        Boolean isTop = topNoteReqVO.getIsTop();

        Long curUserId = LoginUserContextHolder.getUserId();

        NoteDO noteDO = NoteDO.builder()
                .id(noteId)
                .isTop(isTop)
                .creatorId(curUserId)
                .updateTime(LocalDateTime.now())
                .build();

        int count = noteDOMapper.updateIsTop(noteDO);
        if (count == 0) {
            throw new BizException(ResponseCodeEnum.NOTE_FAIL_OPERATE);
        }

        String noteDetailKey = RedisKeyConstants.buildNoteDetailKey(noteId);
        redisTemplate.delete(noteDetailKey);

        rocketMQTemplate.syncSend(MQConstants.TOPIC_DELETE_NOTE_LOCAL_CACHE, noteId);
        return Response.success();
    }

    @Override
    public Response<?> likeNote(LikeNoteReqVO likeNoteReqVO) {
        Long noteId = likeNoteReqVO.getId();
        Long curUserId = LoginUserContextHolder.getUserId();
        // 1. 校验被点赞的笔记是否存在
        Long creatorId = checkIfNoteExistAndGetCreatorId(noteId);
        // 2. 判断目标笔记，是否已经点赞过
        String bloomFilterKey = RedisKeyConstants.buildBloomUserNoteLikeListKey(curUserId);

        Long result1 = RedisLuaScriptUtils.execute(redisTemplate, Long.class, "lua/bloom_note_like_check.lua", bloomFilterKey, noteId);
        NoteLikeLuaResultEnum noteLikeLuaResultEnum = NoteLikeLuaResultEnum.valueOf(result1);
        String userNoteLikeKey = RedisKeyConstants.buildUserNoteLikeZSetKey(curUserId);


        switch (noteLikeLuaResultEnum) {
            case NOT_EXIST -> {
                int count = noteLikeDOMapper.selectCountByUserIdAndNoteId(curUserId, noteId);
                long expireSeconds = 60 * 60 * 24 + RandomUtil.randomInt(60 * 60 * 24);
                if (count > 0) {
                    // 异步初始化过滤器
                    threadPoolTaskExecutor.submit(() -> {
                        batchAddNoteLike2BloomAndExpire(curUserId, expireSeconds, bloomFilterKey);
                    });
                    throw new BizException(ResponseCodeEnum.NOTE_ALREADY_LIKED);
                }

                // 添加布隆过滤器
                batchAddNoteLike2BloomAndExpire(curUserId, expireSeconds, bloomFilterKey);
                RedisLuaScriptUtils.execute(redisTemplate, Long.class, "lua/bloom_add_note_like_and_expire.lua", bloomFilterKey, noteId, expireSeconds);
            }
            // 布隆过滤器存在误判，可能里面没有对应noteId，但被判断存在
            case NOTE_LIKED -> {
                Double score = redisTemplate.opsForZSet().score(userNoteLikeKey, noteId);
                if (Objects.nonNull(score)) throw new BizException(ResponseCodeEnum.NOTE_ALREADY_LIKED);
                // 数据库查询
                int count = noteLikeDOMapper.selectNoteIsLiked(curUserId, noteId);
                if (count > 0) {
                    // 需要异步初始化 ZSET：误判后redis过期，只能查询数据库，而这里会导致zset一直得不到更新
                    asyncInitUserNoteLikesZSet(curUserId, userNoteLikeKey);
                    throw new BizException(ResponseCodeEnum.NOTE_ALREADY_LIKED);
                }
            }
        }

        // 3. 更新用户 ZSET 点赞列表
        log.info("更新zset列表");
        long timestamp = DateUtils.localDateTime2Timestamp(LocalDateTime.now());
        Long result = RedisLuaScriptUtils.execute(redisTemplate, Long.class, "lua/note_like_check_and_update_zset.lua", userNoteLikeKey, noteId, timestamp);

        log.info("=> redis数据添加： result = {}", result);
        if (Objects.equals(result, NoteLikeLuaResultEnum.NOT_EXIST.getCode())) {
            List<NoteLikeDO> noteLikeDOList = noteLikeDOMapper.selectLikedByUserIdAndLimit(curUserId, 100);
            // 数据库存在则批量插入redis
            long expireSeconds = 60 * 60 * 24 + RandomUtil.randomInt(60 * 60 * 24);
            if (CollUtil.isNotEmpty(noteLikeDOList)) {
                Object[] args = buildNoteLikeZSetLuaArgs(noteLikeDOList, expireSeconds);
                // redis中没有key，先将数据库中前100个元素批量插入redis，然后再插入当前元素
                RedisLuaScriptUtils.execute(redisTemplate, Long.class, "lua/batch_add_note_like_zset_and_expire.lua", userNoteLikeKey, args);
                RedisLuaScriptUtils.execute(redisTemplate, Long.class, "lua/note_like_check_and_update_zset.lua", userNoteLikeKey, noteId, timestamp);
            }
            // 数据库中没有元素就直接插入
            List<Object> args = new ArrayList<>();
            args.add(DateUtils.localDateTime2Timestamp(LocalDateTime.now()));
            args.add(noteId);
            args.add(expireSeconds);
            RedisLuaScriptUtils.execute(redisTemplate, Long.class, "lua/batch_add_note_like_zset_and_expire.lua", userNoteLikeKey, args.toArray());

        }
        // 4. 发送 MQ, 将点赞数据落库
        LikeUnlikeNoteMqDTO likeUnlikeNoteMqDTO = LikeUnlikeNoteMqDTO.builder()
                .userId(curUserId)
                .noteId(noteId)
                .type(LikeUnlikeNoteTypeEnum.LIKE.getCode())
                .createTime(LocalDateTime.now())
                .noteCreatorId(creatorId)
                .build();

        Message<String> message = MessageBuilder.withPayload(JsonUtils.toJsonString(likeUnlikeNoteMqDTO)).build();
        String destination = MQConstants.TOPIC_LIKE_OR_UNLIKE + ":" + MQConstants.TAG_LIKE;

        String hashKey = String.valueOf(curUserId);
        rocketMQTemplate.asyncSendOrderly(destination, message, hashKey, new SendCallback() {
            @Override
            public void onSuccess (SendResult sendResult) {
                log.info("MQ like 发送成功");
            }

            @Override
            public void onException (Throwable throwable) {
                log.info("MQ like 发送失败");
            }
        });
        return Response.success();
    }

    @Override
    public Response<?> unlikeNote (UnlikeNoteReqVO unlikeNoteReqVO) {
        Long noteId = unlikeNoteReqVO.getId();
        Long curUserId = LoginUserContextHolder.getUserId();
        // 检验笔记是否存在
        Long creatorId = checkIfNoteExistAndGetCreatorId(noteId);
        // 用布隆过滤器判断是否已经点赞过
        String bloomFilterKey = RedisKeyConstants.buildBloomUserNoteLikeListKey(curUserId);
        Long result = RedisLuaScriptUtils.execute(redisTemplate, Long.class, "lua/bloom_note_unlike_check.lua", bloomFilterKey, noteId);

        NoteUnlikeLuaResultEnum noteUnlikeLuaResultEnum = NoteUnlikeLuaResultEnum.valueOf(result);
        switch (noteUnlikeLuaResultEnum) {
            case NOT_EXIST -> {
                threadPoolTaskExecutor.submit(() -> {
                    long expireSeconds = 60 * 60 * 24 + RandomUtil.randomInt(60 * 60 * 24);
                    batchAddNoteLike2BloomAndExpire(curUserId, expireSeconds, bloomFilterKey);
                });

                int count = noteLikeDOMapper.selectCountByUserIdAndNoteId(curUserId, noteId);
                if (count == 0) throw new BizException(ResponseCodeEnum.NOTE_NOT_LIKED);
            }
            case NOTE_NOT_LIKED -> throw new BizException(ResponseCodeEnum.NOTE_NOT_LIKED);
        }

        // 布隆过滤器判断已点赞，执行删除
        String userNoteLikeZSetKey = RedisKeyConstants.buildUserNoteLikeZSetKey(curUserId);
        redisTemplate.opsForZSet().remove(userNoteLikeZSetKey, noteId);

        // Mq
        LikeUnlikeNoteMqDTO likeUnlikeNoteMqDTO = LikeUnlikeNoteMqDTO.builder()
                .userId(curUserId)
                .noteId(noteId)
                .type(LikeUnlikeNoteTypeEnum.UNLIKE.getCode())
                .createTime(LocalDateTime.now())
                .noteCreatorId(creatorId)
                .build();

        Message<String> message = MessageBuilder.withPayload(JsonUtils.toJsonString(likeUnlikeNoteMqDTO)).build();
        String destination = MQConstants.TOPIC_LIKE_OR_UNLIKE + ":" + MQConstants.TAG_UNLIKE;

        String hashKey = String.valueOf(curUserId);
        rocketMQTemplate.asyncSendOrderly(destination, message, hashKey, new SendCallback() {
            @Override
            public void onSuccess (SendResult sendResult) {
                log.info("MQ unlike 删除成功");
            }

            @Override
            public void onException (Throwable throwable) {
                log.info("MQ unlike 删除失败");
            }
        });

        return Response.success();
    }

    @Override
    public Response<?> collectNote (CollectNoteReqVO collectNoteReqVO) {
        // 检查笔记存在
        Long noteId = collectNoteReqVO.getId();
        Long curUserId = LoginUserContextHolder.getUserId();
        Long creatorId = checkIfNoteExistAndGetCreatorId(noteId);

        // 查询布隆过滤器
        String bloomFilterKey = RedisKeyConstants.buildBloomUserNoteCollectListKey(curUserId);
        String redisKey = RedisKeyConstants.buildUserNoteCollectZSetKey(curUserId);

        Long result = RedisLuaScriptUtils.execute(redisTemplate, Long.class, "lua/bloom_note_collect_check.lua", bloomFilterKey, noteId);
        NoteCollectLuaResultEnum noteCollectLuaResultEnum = NoteCollectLuaResultEnum.valueOf(result);

        switch (noteCollectLuaResultEnum) {
            case NOT_EXIST -> {
                long expireSeconds = 60 * 60 * 24 + RandomUtil.randomInt(60 * 60 * 24);
                int count = noteCollectionDOMapper.selectCountByUserIdAndNoteId(curUserId, noteId);
                if (count > 0) {
                    threadPoolTaskExecutor.submit(() -> batchAddNoteCollection2BloomAndExpire(curUserId, expireSeconds, bloomFilterKey));
                    throw new BizException(ResponseCodeEnum.NOTE_ALREADY_COLLECTED);
                }
                batchAddNoteCollection2BloomAndExpire(curUserId, expireSeconds, bloomFilterKey);
                RedisLuaScriptUtils.execute(redisTemplate, Long.class, "lua/bloom_add_note_collection_and_expire.lua", bloomFilterKey, noteId, expireSeconds);
            }
            case NOTE_COLLECTED -> {
                // 误判情况下需要检测，先从redis查
                Double score = redisTemplate.opsForZSet().score(redisKey, noteId);
                if (Objects.nonNull(score)) throw new BizException(ResponseCodeEnum.NOTE_ALREADY_COLLECTED);
                int count = noteCollectionDOMapper.selectCountByUserIdAndNoteId(curUserId, noteId);
                if (count > 0) {
                    asyncInitUserNoteCollectsZSet(curUserId, redisKey);
                    throw new BizException(ResponseCodeEnum.NOTE_ALREADY_COLLECTED);
                }
            }
        }

        // 笔记未收藏，添加到zset中
        long timestamp = DateUtils.localDateTime2Timestamp(LocalDateTime.now());
        Long result1 = RedisLuaScriptUtils.execute(redisTemplate, Long.class, "lua/note_collect_check_and_update_zset.lua", redisKey, noteId, timestamp);

        if (Objects.equals(result1, NoteCollectLuaResultEnum.NOT_EXIST.getCode())) {
            long expireSeconds = 60 * 60 * 24 + RandomUtil.randomInt(60 * 60 * 24);
            List<NoteCollectionDO> noteCollectionDOList = noteCollectionDOMapper.selectCollectedByUserIdAndLimit(curUserId, 300);

            if (CollUtil.isNotEmpty(noteCollectionDOList)) {
                Object[] args = buildNoteCollectZSetLuaArgs(noteCollectionDOList, expireSeconds);
                RedisLuaScriptUtils.execute(redisTemplate, Long.class, "lua/batch_add_note_collect_zset_and_expire.lua", redisKey, args);
                RedisLuaScriptUtils.execute(redisTemplate, Long.class, "lua/note_collect_check_and_update_zset.lua", redisKey, noteId, timestamp);
            }

            List<Object> args = new ArrayList<>();
            args.add(DateUtils.localDateTime2Timestamp(LocalDateTime.now()));
            args.add(noteId);
            args.add(expireSeconds);
            RedisLuaScriptUtils.execute(redisTemplate, Long.class, "lua/batch_add_note_collect_zset_and_expire.lua", redisKey, args.toArray());
        }

        // 发送mq，异步同步数据库
        CollectUncollectNoteMqDTO collectUnCollectNoteMqDTO = CollectUncollectNoteMqDTO.builder()
                .userId(curUserId)
                .noteId(noteId)
                .type(CollectUncollectNoteTypeEnum.COLLECT.getCode())
                .createTime(LocalDateTime.now())
                .noteCreatorId(creatorId)
                .build();

        String destination = MQConstants.TOPIC_COLLECT_OR_UNCOLLECT + ":" + MQConstants.TAG_COLLECT;
        Message<String> message = MessageBuilder.withPayload(JsonUtils.toJsonString(collectUnCollectNoteMqDTO)).build();
        String hashKey = String.valueOf(curUserId);

        rocketMQTemplate.asyncSendOrderly(destination, message, hashKey, new SendCallback() {
            @Override
            public void onSuccess (SendResult sendResult) {
                log.info("MQ 收藏成功");
            }

            @Override
            public void onException (Throwable throwable) {
                log.info("MQ 收藏失败");
            }
        });
    
        return Response.success();
    }

    @Override
    public Response<?> uncollectNote (UncollectNoteReqVO uncollectNoteReqVO) {
        Long noteId = uncollectNoteReqVO.getId();
        Long curUserId = LoginUserContextHolder.getUserId();
        Long creatorId = checkIfNoteExistAndGetCreatorId(noteId);

        String bloomFilterKey = RedisKeyConstants.buildBloomUserNoteCollectListKey(curUserId);
        String redisKey = RedisKeyConstants.buildUserNoteCollectZSetKey(curUserId);

        Long result = RedisLuaScriptUtils.execute(redisTemplate, Long.class, "lua/bloom_note_uncollect_check.lua", bloomFilterKey, noteId);
        NoteUncollectLuaResultEnum noteUncollectLuaResultEnum = NoteUncollectLuaResultEnum.valueOf(result);

        switch (noteUncollectLuaResultEnum) {
            case NOT_EXIST -> {
                threadPoolTaskExecutor.submit(() -> {
                    long expireSeconds = 60 * 60 * 24 + RandomUtil.randomInt(60 * 60 * 24);
                    batchAddNoteCollection2BloomAndExpire(curUserId, expireSeconds, bloomFilterKey);
                });

                int count = noteCollectionDOMapper.selectCountByUserIdAndNoteId(curUserId, noteId);
                if (count > 0) throw new BizException(ResponseCodeEnum.NOTE_NOT_COLLECTED);
            }
            case NOTE_NOT_COLLECTED -> throw new BizException(ResponseCodeEnum.NOTE_NOT_COLLECTED);
        }

        // 笔记已收藏，从zset中删除
        redisTemplate.opsForZSet().remove(redisKey, noteId);

        // 发送mq异步更改status
        CollectUncollectNoteMqDTO collectUnCollectNoteMqDTO = CollectUncollectNoteMqDTO.builder()
                .userId(curUserId)
                .noteId(noteId)
                .type(CollectUncollectNoteTypeEnum.UNCOLLECT.getCode())
                .createTime(LocalDateTime.now())
                .noteCreatorId(creatorId)
                .build();

        String destination = MQConstants.TOPIC_COLLECT_OR_UNCOLLECT + ":" + MQConstants.TAG_UNCOLLECT;
        Message<String> message = MessageBuilder.withPayload(JsonUtils.toJsonString(collectUnCollectNoteMqDTO)).build();
        String hashKey = String.valueOf(curUserId);

        rocketMQTemplate.asyncSendOrderly(destination, message, hashKey, new SendCallback() {
            @Override
            public void onSuccess (SendResult sendResult) {
                log.info("MQ db取消收藏成功");
            }

            @Override
            public void onException (Throwable throwable) {
                log.info("MQ db取消收藏失败");
            }
        });

        return Response.success();
    }

    @Override
    public Response<FindPublishedNoteListRspVO> findPublishedNoteList (FindPublishedNoteListReqVO findPublishedNoteListReqVO) {
        Long userId = findPublishedNoteListReqVO.getUserId();
        Long cursor = findPublishedNoteListReqVO.getCursor();

        FindPublishedNoteListRspVO findPublishedNoteListRspVO = null;
        // 从缓存中查询
        String publishedNoteListKey = RedisKeyConstants.buildPublishedNoteListKey(userId);
        String noteItemListJson = redisTemplate.opsForValue().get(publishedNoteListKey).toString();
        if (StringUtils.isNotBlank(noteItemListJson)) {
            try {
                List<NoteItemRspVO> noteItemRspVOList = JsonUtils.parseList(noteItemListJson, NoteItemRspVO.class);
                noteItemRspVOList = noteItemRspVOList.stream()
                        .sorted(Comparator.comparing(NoteItemRspVO::getNoteId).reversed())
                        .toList();

                Optional<Long> nextCursor = noteItemRspVOList.stream()
                        .map(NoteItemRspVO::getNoteId)
                        .min(Long::compareTo);

                findPublishedNoteListRspVO = FindPublishedNoteListRspVO.builder()
                        .nextCursor(nextCursor.get())
                        .notes(noteItemRspVOList)
                        .build();

                return PageResponse.success(findPublishedNoteListRspVO);
            } catch(Exception e) {
                log.error("NoteItemRspVOList 解析失败");
            }

        }

        List<NoteDO> noteDOList = noteDOMapper.selectPublishedNoteListByUserIdAndCursor(userId, cursor);

        if (CollUtil.isNotEmpty(noteDOList)) {
            List<NoteItemRspVO> noteItemRspVOList = noteDOList.stream()
                    .map(noteDO -> {
                        String cover = StringUtils.isNotBlank(noteDO.getImgUris()) ?
                                StringUtils.split(noteDO.getImgUris(), ",")[0] : null;
                        NoteItemRspVO noteItemRspVO = NoteItemRspVO.builder()
                                .noteId(noteDO.getId())
                                .type(noteDO.getType())
                                .cover(cover)
                                .videoUri(noteDO.getVideoUri())
                                .title(noteDO.getTitle())
                                .creatorId(noteDO.getCreatorId())
                                .build();

                        return noteItemRspVO;
                    })
                    .toList();

            // 调用计数服务获取点赞计数
            List<Long> noteIds = noteDOList.stream().map(NoteDO::getId).toList();
            List<FindNoteCountsByIdRspDTO> countDatas = countRpcService.findByNoteIds(noteIds);
            Map<Long, FindNoteCountsByIdRspDTO> noteIdAndCountDataMap = countDatas.stream().collect(Collectors.toMap(FindNoteCountsByIdRspDTO::getNoteId, v -> v));

            if (CollUtil.isNotEmpty(countDatas)) {
                noteItemRspVOList.forEach(noteItem -> {
                    FindNoteCountsByIdRspDTO findNoteCountsByIdRspDTO = noteIdAndCountDataMap.get(noteItem.getNoteId());
                    noteItem.setLikeTotal(Objects.isNull(findNoteCountsByIdRspDTO.getLikeTotal()) ? "0" : findNoteCountsByIdRspDTO.getLikeTotal().toString());
                });
            }

            Optional<Long> creatorId = noteDOList.stream().map(NoteDO::getCreatorId).findAny();
            FindUserByIdRspDTO userInfo = userRpcService.findUserById(creatorId.get());
            noteItemRspVOList.forEach(noteItem -> {
                noteItem.setAvatar(userInfo.getAvatar());
                noteItem.setNickname(userInfo.getNickName());
            });

            // 获得该页最早的笔记，作为下一页游标
            Optional<Long> minNoteId = noteDOList.stream().map(NoteDO::getId).min(Long::compareTo);
            findPublishedNoteListRspVO = FindPublishedNoteListRspVO.builder()
                    .notes(noteItemRspVOList)
                    .nextCursor(minNoteId.get())
                    .build();

            // 缓存第一页数据
            if (Objects.isNull(cursor)) {
                syncFirstPagePublishedNoteList2Redis(noteItemRspVOList, publishedNoteListKey);
            }
        }

        return Response.success(findPublishedNoteListRspVO);
    }

    private void syncFirstPagePublishedNoteList2Redis(List<NoteItemRspVO> noteItemRspVOList, String publishedNoteListKey) {
        threadPoolTaskExecutor.submit(() -> {
            String noteItemRspVOJsonStr = JsonUtils.toJsonString(noteItemRspVOList);
            long expireSeconds = 60 * 60  + RandomUtil.randomInt(60 * 60 );
            redisTemplate.opsForValue().set(publishedNoteListKey, noteItemRspVOJsonStr, expireSeconds, TimeUnit.SECONDS);
        });
    }
    private void asyncInitUserNoteLikesZSet (Long curUserId, String userNoteLikeKey) {
        threadPoolTaskExecutor.submit(() -> {
            boolean hasKey = redisTemplate.hasKey(userNoteLikeKey);
            if (!hasKey) {
                List<NoteLikeDO> noteLikeDOList = noteLikeDOMapper.selectNoteLikeDOListByUserId(curUserId);
                if (CollUtil.isNotEmpty(noteLikeDOList)) {
                    long expireSeconds = 60*60*24 + RandomUtil.randomInt(60*60*24);
                    Object [] args = buildNoteLikeZSetLuaArgs(noteLikeDOList, expireSeconds);
                    RedisLuaScriptUtils.execute(redisTemplate, Long.class, "lua/batch_add_note_like_zset_and_expire.lua", userNoteLikeKey, args);
                }
            }
        });
    }

    private void asyncInitUserNoteCollectsZSet (Long curUserId, String userNoteCollectKey) {
        threadPoolTaskExecutor.submit(() -> {
            boolean hasKey = redisTemplate.hasKey(userNoteCollectKey);
            if (!hasKey) {
                List<NoteCollectionDO> noteCollectDOList = noteCollectionDOMapper.selectNoteCollectionDOListByUserId(curUserId);
                if (CollUtil.isNotEmpty(noteCollectDOList)) {
                    long expireSeconds = 60 * 60 * 24 + RandomUtil.randomInt(60 * 60 * 24);
                    // RedisLuaScriptUtils
                    Object [] args = buildNoteCollectZSetLuaArgs(noteCollectDOList, expireSeconds);
                    RedisLuaScriptUtils.execute(redisTemplate, Long.class, "lua/batch_add_note_collect_zset_and_expire.lua", userNoteCollectKey, args);
                }
            }
        });
    }

    private Object[] buildNoteCollectZSetLuaArgs (List<NoteCollectionDO> noteCollectDOList, long expireSeconds) {
        int argsLength = noteCollectDOList.size() * 2 + 1;
        Object[] args = new Object[argsLength];
        int i = 0;
        for (NoteCollectionDO noteCollectDO : noteCollectDOList) {
            args[i] = DateUtils.localDateTime2Timestamp(noteCollectDO.getCreateTime());
            args[i + 1] = noteCollectDO.getNoteId();
            i += 2;
        }
        args[argsLength - 1] = expireSeconds;

        return args;
    }

    private void batchAddNoteCollection2BloomAndExpire (Long curUserId, long expireSeconds, String bloomFilterKey) {
        try {
            List<NoteCollectionDO> noteCollectDOList = noteCollectionDOMapper.selectNoteCollectionDOListByUserId(curUserId);
            if (Objects.isNull(noteCollectDOList)) {
                return;
            }
            List<Object> args = new ArrayList<>();
            noteCollectDOList.forEach(noteCollectDO -> args.add(noteCollectDO.getUserId()));
            args.add(expireSeconds);

            RedisLuaScriptUtils.execute(redisTemplate, Long.class, "lua/bloom_batch_add_note_collect_and_expire.lua", bloomFilterKey, args.toArray());
        } catch (Exception e) {
            log.error("==> MQ 批量初始化布隆过滤器异常: ", e);
        }
    }

    private void batchAddNoteLike2BloomAndExpire (Long curUserId, long expireSeconds, String bloomFilterKey) {
        try {
            List<NoteLikeDO> noteLikeDOList = noteLikeDOMapper.selectNoteLikeDOListByUserId(curUserId);
            if (Objects.isNull(noteLikeDOList)) {
                return;
            }
            List<Object> args = new ArrayList<>();
            noteLikeDOList.forEach(noteLikeDO -> args.add(noteLikeDO.getUserId()));
            args.add(expireSeconds);

            RedisLuaScriptUtils.execute(redisTemplate, Long.class, "lua/bloom_batch_add_note_like_and_expire.lua", bloomFilterKey, args.toArray());
        } catch (Exception e) {
            log.error("==> MQ 批量初始化布隆过滤器异常: ", e);
        }
    }

    private Long checkIfNoteExistAndGetCreatorId (Long noteId) {
        String noteLocalCacheStr = LOCAL_CACHE.getIfPresent(noteId);
        FindNoteDetailRspVO findNoteDetailRspVO = JsonUtils.parseObject(noteLocalCacheStr, FindNoteDetailRspVO.class);

        if (Objects.isNull(findNoteDetailRspVO)) {
            String noteDetailKey = RedisKeyConstants.buildNoteDetailKey(noteId);
            String noteRedisStr = (String) redisTemplate.opsForValue().get(noteDetailKey);
            findNoteDetailRspVO = JsonUtils.parseObject(noteRedisStr, FindNoteDetailRspVO.class);

            if (Objects.isNull(findNoteDetailRspVO)) {
                Long creatorId = noteDOMapper.selectCreatorIdByNoteId(noteId);
                if (Objects.isNull(creatorId)) {
                    throw new BizException(ResponseCodeEnum.NOTE_NOT_FOUND);
                }

                threadPoolTaskExecutor.submit(() -> {
                    FindNoteDetailReqVO findNoteDetailReqVO = FindNoteDetailReqVO.builder().id(noteId).build();
                    getNoteDetail(findNoteDetailReqVO);
                });

                return creatorId;
            }
        }
        return findNoteDetailRspVO.getCreatorId();
    }

    private static Object[] buildNoteLikeZSetLuaArgs(List<NoteLikeDO> noteLikeDOS, long expireSeconds) {
        int argsLength = noteLikeDOS.size() * 2 + 1; // 每个笔记点赞关系有 2 个参数（score 和 value），最后再跟一个过期时间
        Object[] luaArgs = new Object[argsLength];

        int i = 0;
        for (NoteLikeDO noteLikeDO : noteLikeDOS) {
            luaArgs[i] = DateUtils.localDateTime2Timestamp(noteLikeDO.getCreateTime()); // 点赞时间作为 score
            luaArgs[i + 1] = noteLikeDO.getNoteId();          // 笔记ID 作为 ZSet value
            i += 2;
        }

        luaArgs[argsLength - 1] = expireSeconds; // 最后一个参数是 ZSet 的过期时间
        return luaArgs;
    }
}
