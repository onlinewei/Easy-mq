package com.wei.springbootstarterquickmq.impl;

import com.wei.springbootstarterquickmq.config.QuickMQProperties.Kafka;
import com.wei.springbootstarterquickmq.core.QuickMQTemplate;
import com.wei.springbootstarterquickmq.model.Message;
import com.wei.springbootstarterquickmq.model.MessageResult;
import lombok.extern.slf4j.Slf4j;

import java.util.List;

/**
 * Kafka模板实现（占位符）
 * 
 * @author QuickMQ Team
 * @since 1.0.0
 */
@Slf4j
public class KafkaTemplate implements QuickMQTemplate {
    
    private final Kafka config;
    
    public KafkaTemplate(Kafka config) {
        this.config = config;
        log.info("Kafka模板初始化，引导服务器：{}", config.getBootstrapServers());
    }
    
    @Override
    public MessageResult send(Message message) {
        log.warn("Kafka模板实现尚未完成，消息ID：{}", message.getMessageId());
        return MessageResult.failure(message.getMessageId(), "Kafka模板实现尚未完成");
    }
    
    @Override
    public MessageResult send(String queue, Message message) {
        message.setQueue(queue);
        return send(message);
    }
    
    @Override
    public MessageResult sendToTopic(String topic, Message message) {
        log.warn("Kafka主题消息发送尚未完成，主题：{}，消息ID：{}", topic, message.getMessageId());
        return MessageResult.failure(message.getMessageId(), "Kafka主题消息发送尚未完成");
    }
    
    @Override
    public MessageResult sendDelay(Message message, long delayMillis) {
        log.warn("Kafka延迟消息发送尚未完成，消息ID：{}", message.getMessageId());
        return MessageResult.failure(message.getMessageId(), "Kafka延迟消息发送尚未完成");
    }
    
    @Override
    public MessageResult sendDelay(String queue, Message message, long delayMillis) {
        message.setQueue(queue);
        return sendDelay(message, delayMillis);
    }
    
    @Override
    public MessageResult sendBatch(List<Message> messages) {
        log.warn("Kafka批量消息发送尚未完成，消息数量：{}", messages.size());
        return MessageResult.failure(null, "Kafka批量消息发送尚未完成");
    }
    
    @Override
    public String getMQType() {
        return "Kafka";
    }
} 