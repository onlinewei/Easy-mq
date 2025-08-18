package com.wei.springbootstarterquickmq.model;

import lombok.Data;
import lombok.Builder;
import lombok.NoArgsConstructor;
import lombok.AllArgsConstructor;

import java.io.Serializable;
import java.time.LocalDateTime;
import java.util.Map;

/**
 * 统一消息模型
 * 支持多种MQ的消息格式
 * 
 * @author QuickMQ Team
 * @since 1.0.0
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class Message implements Serializable {
    
    private static final long serialVersionUID = 1L;
    
    /**
     * 消息ID
     */
    private String messageId;
    
    /**
     * 消息内容
     */
    private Object payload;
    
    /**
     * 消息类型
     */
    private String messageType;
    
    /**
     * 队列名称
     */
    private String queue;
    
    /**
     * 主题名称
     */
    private String topic;
    
    /**
     * 路由键
     */
    private String routingKey;
    
    /**
     * 消息头信息
     */
    private Map<String, Object> headers;
    
    /**
     * 消息标签
     */
    private Map<String, String> tags;
    
    /**
     * 消息属性
     */
    private Map<String, Object> properties;
    
    /**
     * 优先级
     */
    private Integer priority;
    
    /**
     * 延迟时间（毫秒）
     */
    private Long delayMillis;
    
    /**
     * 获取延迟时间
     */
    public Long getDelayTime() {
        return delayMillis;
    }
    
    /**
     * 设置延迟时间
     */
    public void setDelayTime(Long delayTime) {
        this.delayMillis = delayTime;
    }
    
    /**
     * 过期时间
     */
    private LocalDateTime expirationTime;
    
    /**
     * 创建时间
     */
    private LocalDateTime createTime;
    
    /**
     * 重试次数
     */
    private Integer retryCount;
    
    /**
     * 最大重试次数
     */
    private Integer maxRetryCount;
    
    /**
     * 消息状态
     */
    private MessageStatus status;
    
    /**
     * 业务键
     */
    private String businessKey;
    
    /**
     * 消息来源
     */
    private String source;
    
    /**
     * 消息目标
     */
    private String target;
    
    /**
     * 是否持久化
     */
    private Boolean persistent;
    
    /**
     * 是否确认
     */
    private Boolean acknowledged;
    
    /**
     * 消息大小（字节）
     */
    private Long size;
    
    /**
     * 压缩类型
     */
    private String compressionType;
    
    /**
     * 加密类型
     */
    private String encryptionType;
    
    /**
     * 消息签名
     */
    private String signature;
    
    /**
     * 创建消息构建器
     */
    public static MessageBuilder builder() {
        return new MessageBuilder();
    }
    
    /**
     * 消息状态枚举
     */
    public enum MessageStatus {
        PENDING,    // 待处理
        SENT,       // 已发送
        DELIVERED,  // 已投递
        PROCESSING, // 处理中
        COMPLETED,  // 已完成
        FAILED,     // 失败
        RETRY,      // 重试中
        EXPIRED,    // 已过期
        CANCELLED   // 已取消
    }
    
    /**
     * 消息构建器
     */
    public static class MessageBuilder {
        private Message message;
        
        public MessageBuilder() {
            this.message = new Message();
            this.message.createTime = LocalDateTime.now();
            this.message.status = MessageStatus.PENDING;
            this.message.retryCount = 0;
            this.message.persistent = true;
            this.message.acknowledged = false;
        }
        
        public MessageBuilder messageId(String messageId) {
            this.message.messageId = messageId;
            return this;
        }
        
        public MessageBuilder payload(Object payload) {
            this.message.payload = payload;
            return this;
        }
        
        public MessageBuilder messageType(String messageType) {
            this.message.messageType = messageType;
            return this;
        }
        
        public MessageBuilder queue(String queue) {
            this.message.queue = queue;
            return this;
        }
        
        public MessageBuilder topic(String topic) {
            this.message.topic = topic;
            return this;
        }
        
        public MessageBuilder routingKey(String routingKey) {
            this.message.routingKey = routingKey;
            return this;
        }
        
        public MessageBuilder headers(Map<String, Object> headers) {
            this.message.headers = headers;
            return this;
        }
        
        public MessageBuilder tags(Map<String, String> tags) {
            this.message.tags = tags;
            return this;
        }
        
        public MessageBuilder priority(Integer priority) {
            this.message.priority = priority;
            return this;
        }
        
        public MessageBuilder delayMillis(Long delayMillis) {
            this.message.delayMillis = delayMillis;
            return this;
        }
        
        public MessageBuilder expirationTime(LocalDateTime expirationTime) {
            this.message.expirationTime = expirationTime;
            return this;
        }
        
        public MessageBuilder businessKey(String businessKey) {
            this.message.businessKey = businessKey;
            return this;
        }
        
        public MessageBuilder source(String source) {
            this.message.source = source;
            return this;
        }
        
        public MessageBuilder target(String target) {
            this.message.target = target;
            return this;
        }
        
        public MessageBuilder persistent(Boolean persistent) {
            this.message.persistent = persistent;
            return this;
        }
        
        public MessageBuilder maxRetryCount(Integer maxRetryCount) {
            this.message.maxRetryCount = maxRetryCount;
            return this;
        }
        
        public Message build() {
            return this.message;
        }
    }
} 