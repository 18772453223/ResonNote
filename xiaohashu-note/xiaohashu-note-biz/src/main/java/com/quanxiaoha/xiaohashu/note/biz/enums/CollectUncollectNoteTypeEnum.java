package com.quanxiaoha.xiaohashu.note.biz.enums;

import lombok.AllArgsConstructor;
import lombok.Getter;


@Getter
@AllArgsConstructor
public enum CollectUncollectNoteTypeEnum {
    // 收藏
    COLLECT(1),
    // 取消收藏
    UNCOLLECT(0),
    ;

    private final Integer code;

}

