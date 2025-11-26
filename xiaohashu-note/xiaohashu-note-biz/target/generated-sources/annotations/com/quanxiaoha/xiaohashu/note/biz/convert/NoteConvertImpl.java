package com.quanxiaoha.xiaohashu.note.biz.convert;

import com.quanxiaoha.xiaohashu.note.biz.domain.dataobject.NoteDO;
import com.quanxiaoha.xiaohashu.note.biz.model.dto.PublishNoteDTO;
import javax.annotation.processing.Generated;

@Generated(
    value = "org.mapstruct.ap.MappingProcessor",
    date = "2025-11-25T21:13:13+0800",
    comments = "version: 1.5.5.Final, compiler: Eclipse JDT (IDE) 3.44.0.v20251118-1623, environment: Java 21.0.9 (Eclipse Adoptium)"
)
public class NoteConvertImpl implements NoteConvert {

    @Override
    public PublishNoteDTO convertDO2DTO(NoteDO bean) {
        if ( bean == null ) {
            return null;
        }

        PublishNoteDTO.PublishNoteDTOBuilder publishNoteDTO = PublishNoteDTO.builder();

        publishNoteDTO.contentUuid( bean.getContentUuid() );
        publishNoteDTO.createTime( bean.getCreateTime() );
        publishNoteDTO.creatorId( bean.getCreatorId() );
        publishNoteDTO.id( bean.getId() );
        publishNoteDTO.imgUris( bean.getImgUris() );
        publishNoteDTO.isContentEmpty( bean.getIsContentEmpty() );
        publishNoteDTO.isTop( bean.getIsTop() );
        publishNoteDTO.status( bean.getStatus() );
        publishNoteDTO.title( bean.getTitle() );
        publishNoteDTO.topicId( bean.getTopicId() );
        publishNoteDTO.topicName( bean.getTopicName() );
        publishNoteDTO.type( bean.getType() );
        publishNoteDTO.updateTime( bean.getUpdateTime() );
        publishNoteDTO.videoUri( bean.getVideoUri() );
        publishNoteDTO.visible( bean.getVisible() );

        return publishNoteDTO.build();
    }

    @Override
    public NoteDO convertDTO2DO(PublishNoteDTO bean) {
        if ( bean == null ) {
            return null;
        }

        NoteDO.NoteDOBuilder noteDO = NoteDO.builder();

        noteDO.contentUuid( bean.getContentUuid() );
        noteDO.createTime( bean.getCreateTime() );
        noteDO.creatorId( bean.getCreatorId() );
        noteDO.id( bean.getId() );
        noteDO.imgUris( bean.getImgUris() );
        noteDO.isContentEmpty( bean.getIsContentEmpty() );
        noteDO.isTop( bean.getIsTop() );
        noteDO.status( bean.getStatus() );
        noteDO.title( bean.getTitle() );
        noteDO.topicId( bean.getTopicId() );
        noteDO.topicName( bean.getTopicName() );
        noteDO.type( bean.getType() );
        noteDO.updateTime( bean.getUpdateTime() );
        noteDO.videoUri( bean.getVideoUri() );
        noteDO.visible( bean.getVisible() );

        return noteDO.build();
    }
}
