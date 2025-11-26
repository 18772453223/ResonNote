package com.quanxiaoha.xiaohashu.comment.biz.retry;

import com.quanxiaoha.framework.common.util.JsonUtils;
import com.quanxiaoha.xiaohashu.comment.biz.model.dto.PublishCommentMqDTO;
import jakarta.annotation.Resource;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.client.producer.SendCallback;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.spring.core.RocketMQTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.messaging.Message;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.retry.RetryCallback;
import org.springframework.retry.annotation.Recover;
import org.springframework.retry.support.RetryTemplate;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;
import org.springframework.stereotype.Component;

import java.time.LocalDateTime;

@Component
@Slf4j
public class SendMqRetryHelper {

    @Resource
    private RocketMQTemplate rocketMQTemplate;

    @Resource
    private RetryTemplate retryTemplate;

    @Resource(name = "taskExecutor")
    private ThreadPoolTaskExecutor executor;

    @Autowired
    private ThreadPoolTaskExecutor threadPoolTaskExecutor;


    public void asyncSend(String topic, PublishCommentMqDTO publishCommentMqDTO) {
        // 构建消息对象，并将 DTO 转成 Json 字符串设置到消息体中
        Message<String> message = MessageBuilder.withPayload(JsonUtils.toJsonString(publishCommentMqDTO))
                .build();

        // 同步发送 MQ
        rocketMQTemplate.asyncSend(topic, message, new SendCallback() {
            @Override
            public void onSuccess (SendResult sendResult) {
                log.info("==> 【发送 MQ 成功】: {}", sendResult);
            }

            @Override
            public void onException (Throwable throwable) {
                log.info("==> 【发送 MQ 异常】: {}", throwable);
                handleRetry(topic, message);
            }
        });
    }

    private void handleRetry(String topic, Message<String> message) {
        // 异步处理
        threadPoolTaskExecutor.submit(() -> {
            try {
                retryTemplate.execute((RetryCallback<Void, RuntimeException>) context -> {
                    log.info("==> 开始重试 MQ 发送, 当前重试次数: {}, 时间: {}", context.getRetryCount() + 1, LocalDateTime.now());
                    // 同步发送 MQ
                    rocketMQTemplate.syncSend(topic, message);
                    return null;
                });
            } catch(Exception e) {
                fallBack(e, topic, message.getPayload());
            }
        });
    }
    @Recover
    public void fallBack(Exception e, String topic, String bodyJson) {
        log.error("异步发送 MQ 失败，异常信息：{}, 进入兜低方案", e.getMessage());
        // todo: 将发送失败消息写入数据库，定时任务重试
    }
}
