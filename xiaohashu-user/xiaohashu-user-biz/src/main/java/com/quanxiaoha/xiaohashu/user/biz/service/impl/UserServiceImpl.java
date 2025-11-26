package com.quanxiaoha.xiaohashu.user.biz.service.impl;

import cn.hutool.core.collection.CollUtil;
import cn.hutool.core.util.RandomUtil;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.google.common.base.Preconditions;
import com.quanxiaoha.framework.biz.context.holder.LoginUserContextHolder;
import com.quanxiaoha.framework.common.enums.DeletedEnum;
import com.quanxiaoha.framework.common.enums.StatusEnum;
import com.quanxiaoha.framework.common.exception.BizException;
import com.quanxiaoha.framework.common.response.Response;
import com.quanxiaoha.framework.common.util.JsonUtils;
import com.quanxiaoha.framework.common.util.ParamUtils;
import com.quanxiaoha.xiaohashu.user.biz.constant.RedisKeyConstants;
import com.quanxiaoha.xiaohashu.user.biz.constant.RoleConstants;
import com.quanxiaoha.xiaohashu.user.biz.domain.dataobject.RoleDO;
import com.quanxiaoha.xiaohashu.user.biz.domain.dataobject.UserDO;
import com.quanxiaoha.xiaohashu.user.biz.domain.dataobject.UserRoleDO;
import com.quanxiaoha.xiaohashu.user.biz.domain.mapper.RoleDOMapper;
import com.quanxiaoha.xiaohashu.user.biz.domain.mapper.UserDOMapper;
import com.quanxiaoha.xiaohashu.user.biz.domain.mapper.UserRoleDOMapper;
import com.quanxiaoha.xiaohashu.user.biz.enums.ResponseCodeEnum;
import com.quanxiaoha.xiaohashu.user.biz.enums.SexEnum;
import com.quanxiaoha.xiaohashu.user.biz.model.vo.UpdateUserInfoReqVO;
import com.quanxiaoha.xiaohashu.user.biz.rpc.DistributedIdGeneratorRpcService;
import com.quanxiaoha.xiaohashu.user.biz.rpc.OssRpcService;
import com.quanxiaoha.xiaohashu.user.biz.service.UserService;
import com.quanxiaoha.xiaohashu.user.dto.req.*;
import com.quanxiaoha.xiaohashu.user.dto.resp.FindUserByIdRspDTO;
import com.quanxiaoha.xiaohashu.user.dto.resp.FindUserByPhoneRspDTO;
import jakarta.annotation.Resource;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.checkerframework.checker.units.qual.K;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.RedisOperations;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.core.SessionCallback;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.multipart.MultipartFile;

import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/**
 * @author: 犬小哈
 * @date: 2024/4/7 15:41
 * @version: v1.0.0
 * @description: 用户业务
 **/
@Service
@Slf4j
public class UserServiceImpl implements UserService {

    @Resource
    private UserDOMapper userDOMapper;

    @Resource
    private OssRpcService ossRpcService;

    @Resource
    private TransactionTemplate transactionTemplate;

    @Resource
    private UserRoleDOMapper userRoleDOMapper;

    @Resource
    private RoleDOMapper roleDOMapper;

    @Resource
    private RedisTemplate<String, Object> redisTemplate;

    @Resource
    private DistributedIdGeneratorRpcService distributedIdGeneratorRpcService;

    @Resource(name = "taskExecutor")
    private ThreadPoolTaskExecutor threadPoolTaskExecutor;

    /**
     * 初始化caffeine缓存
     */
    private static final Cache<Long, FindUserByIdRspDTO> LOCAL_CACHE = Caffeine.newBuilder()
            .initialCapacity(10000) // 设置初始容量为 10000 个条目
            .maximumSize(10000) // 设置缓存的最大容量为 10000 个条目
            .expireAfterWrite(1, TimeUnit.HOURS) // 设置缓存条目在写入后 1 小时过期
            .build();

    /**
     * 更新用户信息
     *
     * @param updateUserInfoReqVO
     * @return
     */
    @Override
    public Response<?> updateUserInfo(UpdateUserInfoReqVO updateUserInfoReqVO) {
        UserDO userDO = new UserDO();
        // 设置当前需要更新的用户 ID
        userDO.setId(LoginUserContextHolder.getUserId());
        // 标识位：是否需要更新
        boolean needUpdate = false;

        // 头像
        MultipartFile avatarFile = updateUserInfoReqVO.getAvatar();

        if (Objects.nonNull(avatarFile)) {
            String avatar = ossRpcService.uploadFile(avatarFile);
            if (StringUtils.isBlank(avatar)) {
                throw new BizException(ResponseCodeEnum.UPLOAD_AVATAR_FAIL);
            }
            userDO.setAvatar(avatar);
            needUpdate = true;
        }

        // 昵称
        String nickname = updateUserInfoReqVO.getNickname();
        if (StringUtils.isNotBlank(nickname)) {
            Preconditions.checkArgument(ParamUtils.checkNickname(nickname), ResponseCodeEnum.NICK_NAME_VALID_FAIL.getErrorMessage());
            userDO.setNickname(nickname);
            needUpdate = true;
        }

        // 小哈书号
        String xiaohashuId = updateUserInfoReqVO.getXiaohashuId();
        if (StringUtils.isNotBlank(xiaohashuId)) {
            Preconditions.checkArgument(ParamUtils.checkXiaohashuId(xiaohashuId), ResponseCodeEnum.XIAOHASHU_ID_VALID_FAIL.getErrorMessage());
            userDO.setXiaohashuId(xiaohashuId);
            needUpdate = true;
        }

        // 性别
        Integer sex = updateUserInfoReqVO.getSex();
        if (Objects.nonNull(sex)) {
            Preconditions.checkArgument(SexEnum.isValid(sex), ResponseCodeEnum.SEX_VALID_FAIL.getErrorMessage());
            userDO.setSex(sex);
            needUpdate = true;
        }

        // 生日
        LocalDate birthday = updateUserInfoReqVO.getBirthday();
        if (Objects.nonNull(birthday)) {
            userDO.setBirthday(birthday);
            needUpdate = true;
        }

        // 个人简介
        String introduction = updateUserInfoReqVO.getIntroduction();
        if (StringUtils.isNotBlank(introduction)) {
            Preconditions.checkArgument(ParamUtils.checkLength(introduction, 100), ResponseCodeEnum.INTRODUCTION_VALID_FAIL.getErrorMessage());
            userDO.setIntroduction(introduction);
            needUpdate = true;
        }

        // 背景图
        MultipartFile backgroundImgFile = updateUserInfoReqVO.getBackgroundImg();
        if (Objects.nonNull(backgroundImgFile)) {
            String backgroundImg = ossRpcService.uploadFile(backgroundImgFile);
            if (StringUtils.isBlank(backgroundImg)) {
                throw new BizException(ResponseCodeEnum.UPLOAD_BACKGROUND_IMG_FAIL);
            }
            userDO.setBackgroundImg(backgroundImg);
            needUpdate = true;
        }

        if (needUpdate) {
            // 更新用户信息
            userDO.setUpdateTime(LocalDateTime.now());
            userDOMapper.updateByPrimaryKeySelective(userDO);
        }
        return Response.success();
    }

    @Override
    @Transactional(rollbackFor = Exception.class)
    public Response<Long> registerUser(RegisterUserReqDTO registerUserReqDTO) {
        String phone = registerUserReqDTO.getPhone();
        UserDO userDO1 = userDOMapper.selectByPhone(phone);

        log.info("==> 用户是否注册, phone: {}, userDO: {}", phone, JsonUtils.toJsonString(userDO1));

        // 若已注册，则直接返回用户 ID
        if (Objects.nonNull(userDO1)) {
            return Response.success(userDO1.getId());
        }

        // Obtain unique xiaohashu ID, INCR will never expire defaultly
        Long xiaohashuId = Long.valueOf(distributedIdGeneratorRpcService.getXiaohashuId());
        Long userId = Long.valueOf(distributedIdGeneratorRpcService.getUserId());

        UserDO userDO = UserDO.builder()
                .id(userId)
                .xiaohashuId(String.valueOf(xiaohashuId))
                .nickname("小红薯" + xiaohashuId)
                .phone(phone)
                .status(StatusEnum.ENABLE.getValue())
                .createTime(LocalDateTime.now())
                .updateTime(LocalDateTime.now())
                .isDeleted(DeletedEnum.NO.getValue())
                .build();

        userDOMapper.insert(userDO);

        UserRoleDO userRoleDO = UserRoleDO.builder()
                .userId(userDO.getId())
                .roleId(RoleConstants.COMMON_USER_ROLE_ID)
                .createTime(LocalDateTime.now())
                .updateTime(LocalDateTime.now())
                .isDeleted(DeletedEnum.NO.getValue())
                .build();

        userRoleDOMapper.insert(userRoleDO);

        // store user roles in Redis
        RoleDO roleDO = roleDOMapper.selectByPrimaryKey(RoleConstants.COMMON_USER_ROLE_ID);
        List<String> roles = new ArrayList<>(1);
        roles.add(roleDO.getRoleKey());

        log.debug("Roles are {}", roles);
        String roleKey = RedisKeyConstants.buildUserRoleKey(userDO.getId());

        log.debug("Role Key is:{}", roleKey);
        redisTemplate.opsForValue().set(roleKey, JsonUtils.toJsonString(roles));
        return Response.success(userDO.getId());
    }

    /**
     * 手机号码查询用户
     *
     * @param reqDTO
     *
     */
    @Override
    public Response<FindUserByPhoneRspDTO> findUserByPhone (FindUserByPhoneReqDTO reqDTO) {
        String phone = reqDTO.getPhone();
        UserDO userDO = userDOMapper.selectByPhone(phone);

        if (Objects.isNull(userDO)) {
            throw new BizException(ResponseCodeEnum.USER_NOT_FOUND);
        }

        FindUserByPhoneRspDTO rspDTO = FindUserByPhoneRspDTO.builder()
                .id(userDO.getId())
                .password(userDO.getPassword())
                .build();

        return Response.success(rspDTO);
    }

    /**
     * 修改密码
     *
     * @param reqDTO
     *
     */
    @Override
    public Response<?> updatePassword (UpdatePasswordReqDTO reqDTO) {
        String encodePassword = reqDTO.getEncodePassword();
        Long userId = LoginUserContextHolder.getUserId();

        UserDO userDO = UserDO.builder()
                .id(userId)
                .password(encodePassword)
                .updateTime(LocalDateTime.now())
                .build();

        userDOMapper.updateByPrimaryKeySelective(userDO);
        return Response.success();
    }

    @Override
    public Response<FindUserByIdRspDTO> findUserById (FindUserByIdReqDTO reqDTO) {
        Long userId = reqDTO.getId();
        String userInfoKey = RedisKeyConstants.buildUserInfoKey(userId);

        // 先从本地缓存中查询
        FindUserByIdRspDTO findUserByIdRspDTOLocalCache = LOCAL_CACHE.getIfPresent(userId);
        log.info("==> 本地缓存；{}", findUserByIdRspDTOLocalCache);
        if (Objects.nonNull(findUserByIdRspDTOLocalCache)) {
            log.info("==> 命中了本地缓存；{}", findUserByIdRspDTOLocalCache);
            return Response.success(findUserByIdRspDTOLocalCache);
        }

        // 查询缓存
        String userInfoValue = (String)redisTemplate.opsForValue().get(userInfoKey);
        if (StringUtils.isNotBlank(userInfoValue)) {
            FindUserByIdRspDTO findUserByIdRspDTO = JsonUtils.parseObject(userInfoValue, FindUserByIdRspDTO.class);
            // 异步线程中将用户信息存入本地缓存
            threadPoolTaskExecutor.submit(() -> {
                if (Objects.nonNull(findUserByIdRspDTO)) {
                    // 写入本地缓存
                    LOCAL_CACHE.put(userId, findUserByIdRspDTO);
                }
            });
            return Response.success(findUserByIdRspDTO);
        }

        // 查询数据库
        UserDO userDO = userDOMapper.selectByPrimaryKey(userId);
        if (Objects.isNull(userDO)) {
            // 为防止缓存穿透，将redis设置空数据，使用线程池异步处理
            threadPoolTaskExecutor.execute(() -> {
                // 设置随机秒数，防止缓存雪崩
                long expireSeconds = 60 + RandomUtil.randomInt(60);
                redisTemplate.opsForValue().set(userInfoKey, "null", expireSeconds, TimeUnit.SECONDS);
            });
            throw new BizException(ResponseCodeEnum.USER_NOT_FOUND);
        }

        FindUserByIdRspDTO rspDTO = FindUserByIdRspDTO.builder()
                .id(userDO.getId())
                .nickName(userDO.getNickname())
                .avatar(userDO.getAvatar())
                .introduction(userDO.getIntroduction())
                .build();

        // 缓存数据
        threadPoolTaskExecutor.submit(() -> {
            // 设置随机秒数，防止缓存雪崩
            long expireSeconds = 60 + RandomUtil.randomInt(60);
            redisTemplate.opsForValue().set(userInfoKey, JsonUtils.toJsonString(rspDTO), expireSeconds, TimeUnit.SECONDS);
        });
        return Response.success(rspDTO);
    }

    @Override
    public Response<List<FindUserByIdRspDTO>> findByIds (FindUsersByIdsReqDTO findUsersByIdsReqDTO) {
        // 先查询缓存
        List<Long> userIds = findUsersByIdsReqDTO.getIds();
        List<String> redisUserInfoKeys = userIds.stream()
                .map(RedisKeyConstants::buildUserInfoKey)
                .toList();

        List<Object> redisUserInfoValues = redisTemplate.opsForValue().multiGet(redisUserInfoKeys);
        if (CollUtil.isNotEmpty(redisUserInfoValues)) {
            // 过滤空元素
            redisUserInfoValues = redisUserInfoValues.stream()
                    .filter(Objects::nonNull)
                    .toList();
        }
        // 如果过滤后的元素数量等于用户 ID 集合数量，则说明缓存中存在所有用户信息
        List<FindUserByIdRspDTO> findUserByIdRspDTOs = new ArrayList<>(redisUserInfoValues.stream()
                .map(value -> JsonUtils.parseObject(value.toString(), FindUserByIdRspDTO.class))
                .toList());
        if (CollUtil.size(userIds) == CollUtil.size(redisUserInfoValues)) {
            return Response.success(findUserByIdRspDTOs);
        }

        // 如果不等于，那么获取其余id并查询数据库
        // 获取缓存存在的ids，使用hashset加快查找
        Set<Long> idsInRedis = new HashSet<>(findUserByIdRspDTOs.stream().map(FindUserByIdRspDTO::getId).toList());
        List<Long> idsNeedQuery = userIds.stream()
                .filter(id -> !idsInRedis.contains(id))
                .toList();

        List<UserDO> userDOs = userDOMapper.selectByIds(idsNeedQuery);
        if (CollUtil.isNotEmpty(userDOs)) {
            List<FindUserByIdRspDTO> dtosInDB = userDOs.stream()
                    .map(userDO -> FindUserByIdRspDTO.builder()
                            .id(userDO.getId())
                            .nickName(userDO.getNickname())
                            .avatar(userDO.getAvatar())
                            .introduction(userDO.getIntroduction())
                            .build())
                    .toList();
            findUserByIdRspDTOs.addAll(dtosInDB);

            List<FindUserByIdRspDTO> finalFindUserByIdRspDTOs = dtosInDB;
            // 异步更新redis
            threadPoolTaskExecutor.submit(() -> {
                Map<Long, FindUserByIdRspDTO> ma = finalFindUserByIdRspDTOs.stream()
                        .collect(Collectors.toMap(FindUserByIdRspDTO::getId, findUserByIdRspDTO -> findUserByIdRspDTO));

                redisTemplate.executePipelined(new SessionCallback<>() {
                    @Override
                    public Object execute (RedisOperations operations) {
                        for (UserDO userDO: userDOs) {
                            Long id = userDO.getId();
                            String userInfoKey = RedisKeyConstants.buildUserInfoKey(id);
                            FindUserByIdRspDTO rspDTO = ma.get(id);
                            String rspDTOval = JsonUtils.toJsonString(rspDTO);
                            long expireSeconds = 60*60*24 + RandomUtil.randomInt(60);

                            operations.opsForValue().set(userInfoKey, rspDTOval, expireSeconds, TimeUnit.SECONDS);
                        }
                        return null;
                    }
                });
            });
        }

        return Response.success(findUserByIdRspDTOs);
    }
}

