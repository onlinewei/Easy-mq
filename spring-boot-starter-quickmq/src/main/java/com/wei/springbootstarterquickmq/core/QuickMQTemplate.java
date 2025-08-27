package com.wei.springbootstarterquickmq.core;

import com.wei.springbootstarterquickmq.model.Message;
import com.wei.springbootstarterquickmq.model.MessageResult;

/**
 * QuickMQ核心模板接口
 * 提供统一的消息发送和接收方法
 * 
 * @author QuickMQ Team
 * @since 1.0.0
 */
public interface QuickMQTemplate {
    
    /**
     * 发送消息
     * 
     * @param message 消息对象
     * @return 发送结果
     */
    MessageResult send(Message message);
    
    /**
     * 发送消息到指定队列
     * 
     * @param queue 队列名称
     * @param message 消息对象
     * @return 发送结果
     */
    MessageResult send(String queue, Message message);
    
    /**
     * 发送消息到指定主题
     * 
     * @param topic 主题名称
     * @param message 消息对象
     * @return 发送结果
     */
    MessageResult sendToTopic(String topic, Message message);
    
    /**
     * 发送延迟消息
     * 
     * @param message 消息对象
     * @param delayMillis 延迟毫秒数
     * @return 发送结果
     */
    MessageResult sendDelay(Message message, long delayMillis);
    
    /**
     * 发送延迟消息到指定队列
     * 
     * @param queue 队列名称
     * @param message 消息对象
     * @param delayMillis 延迟毫秒数
     * @return 发送结果
     */
    MessageResult sendDelay(String queue, Message message, long delayMillis);
    
    /**
     * 批量发送消息
     * 
     * @param messages 消息列表
     * @return 发送结果
     */
    MessageResult sendBatch(java.util.List<Message> messages);
    
    /**
     * 便捷发送：仅传入载荷
     */
    default MessageResult send(Object payload) {
        Message message = Message.builder().payload(payload).build();
        return send(message);
    }
    
    /**
     * 便捷发送：指定队列和载荷
     */
    default MessageResult send(String queue, Object payload) {
        Message message = Message.builder().queue(queue).payload(payload).build();
        return send(message);
    }
    
    /**
     * 便捷发送主题消息：指定主题与载荷
     */
    default MessageResult sendToTopic(String topic, Object payload) {
        Message message = Message.builder().topic(topic).payload(payload).build();
        return sendToTopic(topic, message);
    }
    
    /**
     * 便捷发送延迟消息：仅传载荷与延迟
     */
    default MessageResult sendDelay(Object payload, long delayMillis) {
        Message message = Message.builder().payload(payload).build();
        return sendDelay(message, delayMillis);
    }
    
    /**
     * 便捷批量发送：将载荷列表映射为消息并发送
     */
    default MessageResult sendBatchPayloads(java.util.List<?> payloads, String queue) {
        java.util.List<Message> messages = new java.util.ArrayList<>(payloads.size());
        for (Object payload : payloads) {
            messages.add(Message.builder().queue(queue).payload(payload).build());
        }
        return sendBatch(messages);
    }
    
    /**
     * 获取MQ类型
     * 
     * @return MQ类型
     */
    String getMQType();
} 