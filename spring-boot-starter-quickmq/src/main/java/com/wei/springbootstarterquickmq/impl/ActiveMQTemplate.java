package com.wei.springbootstarterquickmq.impl;

import com.wei.springbootstarterquickmq.config.QuickMQProperties.ActiveMQ;
import com.wei.springbootstarterquickmq.core.QuickMQTemplate;
import com.wei.springbootstarterquickmq.model.Message;
import com.wei.springbootstarterquickmq.model.MessageResult;
import lombok.extern.slf4j.Slf4j;

import java.util.List;

/**
 * ActiveMQ模板实现（占位符）
 * 
 * @author QuickMQ Team
 * @since 1.0.0
 */
@Slf4j
public class ActiveMQTemplate implements QuickMQTemplate {
    
    private final ActiveMQ config;
    
    public ActiveMQTemplate(ActiveMQ config) {
        this.config = config;
        log.info("ActiveMQ模板初始化，代理URL：{}", config.getBrokerUrl());
    }
    
    @Override
    public MessageResult send(Message message) {
        log.warn("ActiveMQ模板实现尚未完成，消息ID：{}", message.getMessageId());
        return MessageResult.failure(message.getMessageId(), "ActiveMQ模板实现尚未完成");
    }
    
    @Override
    public MessageResult send(String queue, Message message) {
        message.setQueue(queue);
        return send(message);
    }
    
    @Override
    public MessageResult sendToTopic(String topic, Message message) {
        log.warn("ActiveMQ主题消息发送尚未完成，主题：{}，消息ID：{}", topic, message.getMessageId());
        return MessageResult.failure(message.getMessageId(), "ActiveMQ主题消息发送尚未完成");
    }
    
    @Override
    public MessageResult sendDelay(Message message, long delayMillis) {
        log.warn("ActiveMQ延迟消息发送尚未完成，消息ID：{}", message.getMessageId());
        return MessageResult.failure(message.getMessageId(), "ActiveMQ延迟消息发送尚未完成");
    }
    
    @Override
    public MessageResult sendDelay(String queue, Message message, long delayMillis) {
        message.setQueue(queue);
        return sendDelay(message, delayMillis);
    }
    
    @Override
    public MessageResult sendBatch(List<Message> messages) {
        log.warn("ActiveMQ批量消息发送尚未完成，消息数量：{}", messages.size());
        return MessageResult.failure(null, "ActiveMQ批量消息发送尚未完成");
    }
    
    @Override
    public String getMQType() {
        return "ActiveMQ";
    }
} 