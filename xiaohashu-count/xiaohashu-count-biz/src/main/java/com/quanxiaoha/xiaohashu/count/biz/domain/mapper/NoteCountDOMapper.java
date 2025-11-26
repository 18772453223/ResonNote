package com.quanxiaoha.xiaohashu.count.biz.domain.mapper;

import com.quanxiaoha.xiaohashu.count.biz.domain.dataobject.NoteCountDO;
import org.apache.ibatis.annotations.Param;

import java.util.List;

public interface NoteCountDOMapper {
    int deleteByPrimaryKey(Long id);

    int insert(NoteCountDO record);

    int insertSelective(NoteCountDO record);

    NoteCountDO selectByPrimaryKey(Long id);

    int updateByPrimaryKeySelective(NoteCountDO record);

    int updateByPrimaryKey(NoteCountDO record);

    /**
     * 添加笔记计数记录或更新笔记点赞数
     * @param count
     * @param noteId
     * @return
     */
    int upsertLikeTotalByNoteId(@Param("count") Integer count, @Param("noteId") Long noteId);

    /**
     * 添加笔记计数记录或更新笔记收藏数
     * @param count
     * @param noteId
     * @return
     */
    int upsertCollectTotalByNoteId(@Param("count") Integer count, @Param("noteId") Long noteId);

    /**
     * 添加笔记计数记录或更新笔记评论数
     * @param count
     * @param noteId
     * @return
     */
    int upsertCommentTotalByNoteId(@Param("count") Integer count, @Param("noteId") Long noteId);

    List<NoteCountDO> selectByNoteIds(@Param("noteId") List<Long> noteIds);
}