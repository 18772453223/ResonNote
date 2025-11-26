package com.quanxiaoha.xiaohashu.kv.biz.consumer;

import com.quanxiaoha.framework.common.util.JsonUtils;
import com.quanxiaoha.xiaohashu.kv.biz.constant.MQConstants;
import com.quanxiaoha.xiaohashu.kv.biz.dto.PublishNoteDTO;
import com.quanxiaoha.xiaohashu.kv.biz.service.NoteContentService;
import com.quanxiaoha.xiaohashu.kv.dto.req.AddNoteContentReqDTO;
import jakarta.annotation.Resource;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.apache.rocketmq.common.message.Message;
import org.apache.rocketmq.spring.annotation.RocketMQMessageListener;
import org.apache.rocketmq.spring.core.RocketMQListener;
import org.springframework.stereotype.Component;

@RocketMQMessageListener(topic = MQConstants.TOPIC_PUBLISH_NOTE_TRANSACTION,
consumerGroup = "xiaohashu_group_" + MQConstants.TOPIC_PUBLISH_NOTE_TRANSACTION)
@Component
@Slf4j
public class SaveNoteContentConsumer implements RocketMQListener<Message> {

    @Resource
    private NoteContentService noteContentService;

    @Override
    public void onMessage (Message message) {

        String bodyJsonStr = new String(message.getBody());
        if (StringUtils.isNotBlank(bodyJsonStr)) {
            PublishNoteDTO publishNoteDTO = JsonUtils.parseObject(bodyJsonStr, PublishNoteDTO.class);
            String content = publishNoteDTO.getContent();
            String uuid = publishNoteDTO.getContentUuid();

            noteContentService.addNoteContent(AddNoteContentReqDTO.builder()
                    .uuid(uuid)
                    .content(content)
                    .build());
        }
    }
}
