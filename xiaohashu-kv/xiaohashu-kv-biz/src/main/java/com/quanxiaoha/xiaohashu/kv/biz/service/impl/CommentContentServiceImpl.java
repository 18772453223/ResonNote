package com.quanxiaoha.xiaohashu.kv.biz.service.impl;

import cn.hutool.core.collection.CollUtil;
import com.quanxiaoha.framework.common.response.Response;
import com.quanxiaoha.xiaohashu.kv.biz.domain.dataobject.CommentContentDO;
import com.quanxiaoha.xiaohashu.kv.biz.domain.dataobject.CommentContentPrimaryKey;
import com.quanxiaoha.xiaohashu.kv.biz.domain.repository.CommentContentRepository;
import com.quanxiaoha.xiaohashu.kv.biz.service.CommentContentService;
import com.quanxiaoha.xiaohashu.kv.dto.req.BatchAddCommentContentReqDTO;
import com.quanxiaoha.xiaohashu.kv.dto.req.BatchFindCommentContentReqDTO;
import com.quanxiaoha.xiaohashu.kv.dto.req.CommentContentReqDTO;
import com.quanxiaoha.xiaohashu.kv.dto.req.FindCommentContentReqDTO;
import com.quanxiaoha.xiaohashu.kv.dto.rsp.FindCommentContentRspDTO;
import jakarta.annotation.Resource;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.cassandra.core.CassandraTemplate;
import org.springframework.stereotype.Service;

import java.util.*;

@Service
@Slf4j
public class CommentContentServiceImpl implements CommentContentService {

    @Resource
    private CassandraTemplate cassandraTemplate;

    @Resource
    private CommentContentRepository commentContentRepository;

    @Override
    public Response<?> batchAddCommentContent (BatchAddCommentContentReqDTO batchAddCommentContentReqDTO) {
        List<CommentContentReqDTO> commentContentReqDTOList = batchAddCommentContentReqDTO.getComments();
        List<CommentContentDO> commentContentDOList = null;

        for (CommentContentReqDTO commentContentReqDTO : commentContentReqDTOList) {
            CommentContentPrimaryKey primaryKey = CommentContentPrimaryKey.builder()
                    .noteId(commentContentReqDTO.getNoteId())
                    .yearMonth(commentContentReqDTO.getYearMonth())
                    .contentId(UUID.fromString(commentContentReqDTO.getContentId()))
                    .build();

            commentContentDOList.add(new CommentContentDO(primaryKey, commentContentReqDTO.getContent()));
        }

        cassandraTemplate.batchOps()
                .insert(commentContentDOList)
                .execute();

        return Response.success();
    }

    @Override
    public Response<?> batchFindCommentContent (BatchFindCommentContentReqDTO batchFindCommentContentReqDTO) {
        List<String> yearMonthList = batchFindCommentContentReqDTO.getCommentContentKeys().stream()
                .map(FindCommentContentReqDTO::getYearMonth)
                .toList();

        List<UUID> contentIdList = batchFindCommentContentReqDTO.getCommentContentKeys().stream()
                .map(key -> UUID.fromString(key.getContentId()))
                .toList();

        Long noteId = batchFindCommentContentReqDTO.getNoteId();

        List<CommentContentDO> commentContent = commentContentRepository.findByPrimaryKeyNoteIdAndPrimaryKeyYearMonthInAndPrimaryKeyContentIdIn(noteId, yearMonthList, contentIdList);
        List<FindCommentContentRspDTO> findCommentContentRspDTOList = new ArrayList<>();

        if (CollUtil.isNotEmpty(commentContent)) {
            for (CommentContentDO commentContentDO : commentContent) {
                findCommentContentRspDTOList.add(FindCommentContentRspDTO.builder()
                                .content(commentContentDO.getContent())
                                .contentId(commentContentDO.getPrimaryKey().getContentId().toString())
                                .build()
                );
            }
        }

        return Response.success(findCommentContentRspDTOList);
    }
}
