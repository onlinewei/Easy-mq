package com.wei.springbootstarterquickmq.impl;

import com.wei.springbootstarterquickmq.config.QuickMQProperties.RocketMQ;
import com.wei.springbootstarterquickmq.core.QuickMQTemplate;
import com.wei.springbootstarterquickmq.model.Message;
import com.wei.springbootstarterquickmq.model.MessageResult;
import lombok.extern.slf4j.Slf4j;

import java.util.List;

/**
 * RocketMQ模板实现（占位符）
 * 
 * @author QuickMQ Team
 * @since 1.0.0
 */
@Slf4j
public class RocketMQTemplate implements QuickMQTemplate {
    
    private final RocketMQ config;
    
    public RocketMQTemplate(RocketMQ config) {
        this.config = config;
        log.info("RocketMQ模板初始化，名称服务器：{}", config.getNameServer());
    }
    
    @Override
    public MessageResult send(Message message) {
        log.warn("RocketMQ模板实现尚未完成，消息ID：{}", message.getMessageId());
        return MessageResult.failure(message.getMessageId(), "RocketMQ模板实现尚未完成");
    }
    
    @Override
    public MessageResult send(String queue, Message message) {
        message.setQueue(queue);
        return send(message);
    }
    
    @Override
    public MessageResult sendToTopic(String topic, Message message) {
        log.warn("RocketMQ主题消息发送尚未完成，主题：{}，消息ID：{}", topic, message.getMessageId());
        return MessageResult.failure(message.getMessageId(), "RocketMQ主题消息发送尚未完成");
    }
    
    @Override
    public MessageResult sendDelay(Message message, long delayMillis) {
        log.warn("RocketMQ延迟消息发送尚未完成，消息ID：{}", message.getMessageId());
        return MessageResult.failure(message.getMessageId(), "RocketMQ延迟消息发送尚未完成");
    }
    
    @Override
    public MessageResult sendDelay(String queue, Message message, long delayMillis) {
        message.setQueue(queue);
        return sendDelay(message, delayMillis);
    }
    
    @Override
    public MessageResult sendBatch(List<Message> messages) {
        log.warn("RocketMQ批量消息发送尚未完成，消息数量：{}", messages.size());
        return MessageResult.failure(null, "RocketMQ批量消息发送尚未完成");
    }
    
    @Override
    public String getMQType() {
        return "RocketMQ";
    }
} 