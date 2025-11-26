package com.quanxiaoha.xiaohashu.count.biz.enums;

import lombok.AllArgsConstructor;
import lombok.Getter;

import java.util.Objects;


@Getter
@AllArgsConstructor
public enum CollectUncollectNoteTypeEnum {
    // 点赞
    COLLECT(1),
    // 取消点赞
    UNCOLLECT(0),
    ;

    private final Integer code;

    public static CollectUncollectNoteTypeEnum valueOf(Integer code) {
        for (CollectUncollectNoteTypeEnum value : CollectUncollectNoteTypeEnum.values()) {
            if (Objects.equals(value.getCode(), code)) {
                return value;
            }
        }
        return null;
    }
}
