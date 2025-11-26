package com.quanxiaoha.xiaohashu.kv.dto.req;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Builder
@AllArgsConstructor
@NoArgsConstructor
@Data
public class AddNoteContentReqDTO {
    @NotNull(message = "笔记UUID不能为空")
    private String uuid;

    @NotBlank(message = "笔记内容不能为空")
    private String content;
}
