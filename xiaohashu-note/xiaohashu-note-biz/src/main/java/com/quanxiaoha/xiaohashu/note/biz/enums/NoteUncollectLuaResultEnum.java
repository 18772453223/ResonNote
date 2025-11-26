package com.quanxiaoha.xiaohashu.note.biz.enums;

import lombok.AllArgsConstructor;
import lombok.Getter;

import java.util.Objects;

@Getter
@AllArgsConstructor
public enum NoteUncollectLuaResultEnum {
    // 笔记已收藏
    NOTE_COLLECTED(1L),
    // 布隆过滤器不存在
    NOT_EXIST(-1L),
    // 笔记未收藏
    NOTE_NOT_COLLECTED(0L),
    ;

    private final Long code;

    public static NoteUncollectLuaResultEnum valueOf(Long code) {
        for (NoteUncollectLuaResultEnum noteUncollectLuaResultEnum : NoteUncollectLuaResultEnum.values()) {
            if (Objects.equals(code, noteUncollectLuaResultEnum.code)) {
                return noteUncollectLuaResultEnum;
            }
        }
        return null;
    }
}
