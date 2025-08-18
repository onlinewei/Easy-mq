package com.wei.springbootstarterquickmq.core;

import com.wei.springbootstarterquickmq.model.Message;
import com.wei.springbootstarterquickmq.model.MessageResult;

import java.util.List;
import java.util.concurrent.CompletableFuture;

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
    MessageResult sendBatch(List<Message> messages);
    
    /**
     * 异步发送消息
     * 
     * @param message 消息对象
     * @return 异步结果
     */
    CompletableFuture<MessageResult> sendAsync(Message message);
    
    /**
     * 异步发送消息到指定队列或主题
     * 
     * @param destination 队列名称或主题名称
     * @param message 消息对象
     * @return 异步结果
     */
    CompletableFuture<MessageResult> sendAsync(String destination, Message message);
    
    /**
     * 发送优先级消息
     * 
     * @param message 消息对象
     * @param priority 优先级
     * @return 发送结果
     */
    MessageResult sendWithPriority(Message message, int priority);
    
    /**
     * 发送带TTL的消息
     * 
     * @param message 消息对象
     * @param ttlMillis TTL毫秒数
     * @return 发送结果
     */
    MessageResult sendWithTTL(Message message, long ttlMillis);
    
    /**
     * 发送带标签的消息
     * 
     * @param message 消息对象
     * @param tags 标签映射
     * @return 发送结果
     */
    MessageResult sendWithTags(Message message, java.util.Map<String, String> tags);
    
    /**
     * 发送带头信息的消息
     * 
     * @param message 消息对象
     * @param headers 头信息映射
     * @return 发送结果
     */
    MessageResult sendWithHeaders(Message message, java.util.Map<String, Object> headers);
    
    /**
     * 事务性发送消息
     * 
     * @param messages 消息列表
     * @return 发送结果
     */
    MessageResult sendInTransaction(List<Message> messages);
    
    /**
     * 事务性发送消息（带回滚）
     * 
     * @param messages 消息列表
     * @param rollbackOnError 是否在错误时回滚
     * @return 发送结果
     */
    MessageResult sendInTransaction(List<Message> messages, boolean rollbackOnError);
    
    /**
     * 发送消息到死信队列
     * 
     * @param message 消息对象
     * @param reason 死信原因
     * @return 发送结果
     */
    MessageResult sendToDeadLetter(Message message, String reason);
    
    /**
     * 发送消息到死信队列（带重试）
     * 
     * @param message 消息对象
     * @param reason 死信原因
     * @param retryCount 重试次数
     * @return 发送结果
     */
    MessageResult sendToDeadLetter(Message message, String reason, int retryCount);
    
    /**
     * 发送消息到死信队列（带延迟重试）
     * 
     * @param message 消息对象
     * @param reason 死信原因
     * @param retryCount 重试次数
     * @param retryDelay 重试延迟
     * @return 发送结果
     */
    MessageResult sendToDeadLetter(Message message, String reason, int retryCount, long retryDelay);
    
    /**
     * 发送消息到死信队列（带指数退避）
     * 
     * @param message 消息对象
     * @param reason 死信原因
     * @param retryCount 重试次数
     * @param baseDelay 基础延迟
     * @param multiplier 倍数
     * @return 发送结果
     */
    MessageResult sendToDeadLetter(Message message, String reason, int retryCount, long baseDelay, double multiplier);
    
    /**
     * 发送消息到死信队列（带最大延迟）
     * 
     * @param message 消息对象
     * @param reason 死信原因
     * @param retryCount 重试次数
     * @param baseDelay 基础延迟
     * @param multiplier 倍数
     * @param maxDelay 最大延迟
     * @return 发送结果
     */
    MessageResult sendToDeadLetter(Message message, String reason, int retryCount, long baseDelay, double multiplier, long maxDelay);
    
    /**
     * 发送消息到死信队列（带自定义策略）
     * 
     * @param message 消息对象
     * @param reason 死信原因
     * @param retryPolicy 重试策略
     * @return 发送结果
     */
    MessageResult sendToDeadLetter(Message message, String reason, RetryPolicy retryPolicy);
    
    /**
     * 获取MQ类型
     * 
     * @return MQ类型
     */
    String getMQType();
    
    /**
     * 获取MQ状态
     * 
     * @return MQ状态
     */
    MQStatus getStatus();
    
    /**
     * 健康检查
     * 
     * @return 是否健康
     */
    boolean isHealthy();
    
    /**
     * 获取统计信息
     * 
     * @return 统计信息
     */
    MQStatistics getStatistics();
    
    /**
     * 关闭连接
     */
    void close();
    
    /**
     * 重试策略接口
     */
    interface RetryPolicy {
        /**
         * 获取最大重试次数
         */
        int getMaxRetries();
        
        /**
         * 获取基础延迟
         */
        long getBaseDelay();
        
        /**
         * 获取倍数
         */
        double getMultiplier();
        
        /**
         * 获取最大延迟
         */
        long getMaxDelay();
        
        /**
         * 是否启用指数退避
         */
        boolean isExponentialBackoff();
        
        /**
         * 获取重试策略类型
         */
        String getStrategy();
    }
    
    /**
     * MQ状态枚举
     */
    enum MQStatus {
        CONNECTING,    // 连接中
        CONNECTED,     // 已连接
        DISCONNECTED,  // 已断开
        ERROR,         // 错误状态
        UNKNOWN        // 未知状态
    }
    
    /**
     * MQ统计信息接口
     */
    interface MQStatistics {
        /**
         * 获取发送消息总数
         */
        long getTotalSent();
        
        /**
         * 获取发送成功消息数
         */
        long getSuccessSent();
        
        /**
         * 获取发送失败消息数
         */
        long getFailedSent();
        
        /**
         * 获取接收消息总数
         */
        long getTotalReceived();
        
        /**
         * 获取处理成功消息数
         */
        long getSuccessProcessed();
        
        /**
         * 获取处理失败消息数
         */
        long getFailedProcessed();
        
        /**
         * 获取当前连接数
         */
        int getCurrentConnections();
        
        /**
         * 获取最大连接数
         */
        int getMaxConnections();
        
        /**
         * 获取平均响应时间
         */
        double getAverageResponseTime();
        
        /**
         * 获取吞吐量（消息/秒）
         */
        double getThroughput();
    }
} 