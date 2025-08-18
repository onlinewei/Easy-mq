package com.wei.springbootstarterquickmq.retry;

import com.wei.springbootstarterquickmq.annotation.QuickMQListener;
import com.wei.springbootstarterquickmq.core.QuickMQTemplate;
import com.wei.springbootstarterquickmq.listener.MessageListener;
import com.wei.springbootstarterquickmq.listener.MessageProcessResult;
import com.wei.springbootstarterquickmq.model.Message;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * 消息重试处理器
 * 集成重试机制到消息处理流程中
 * 
 * @author QuickMQ Team
 * @since 1.0.0
 */
@Slf4j
@Component
public class MessageRetryProcessor {
    
    @Autowired
    private QuickMQTemplate quickMQTemplate;
    
    private final ScheduledExecutorService scheduler;
    private final ConcurrentHashMap<String, RetryContext> retryContexts;
    
    public MessageRetryProcessor() {
        this.scheduler = java.util.concurrent.Executors.newScheduledThreadPool(4);
        this.retryContexts = new ConcurrentHashMap<>();
    }
    
    /**
     * 处理消息重试
     */
    public MessageProcessResult processWithRetry(Message message, MessageListener listener, QuickMQListener annotation) {
        try {
            // 检查是否需要重试
            if (annotation.maxRetries() <= 0) {
                return listener.onMessage(message);
            }
            
            // 创建重试策略
            RetryPolicyImpl retryPolicy = RetryPolicyImpl.exponentialBackoff(
                annotation.maxRetries(),
                annotation.retryDelay(),
                annotation.retryMultiplier(),
                annotation.maxRetryDelay()
            );
            
            // 执行消息处理
            return executeWithRetry(message, listener, retryPolicy, annotation);
            
        } catch (Exception e) {
            log.error("消息重试处理失败，消息ID：{}", message.getMessageId(), e);
            return MessageProcessResult.failure(message.getMessageId(), e.getMessage());
        }
    }
    
    /**
     * 执行带重试的消息处理
     */
    private MessageProcessResult executeWithRetry(Message message, MessageListener listener, 
                                                RetryPolicyImpl retryPolicy, QuickMQListener annotation) {
        int retryCount = 0;
        Exception lastException = null;
        
        while (retryCount <= retryPolicy.getMaxRetries()) {
            try {
                // 执行消息处理
                MessageProcessResult result = listener.onMessage(message);
                
                if (result.getSuccess()) {
                    // 处理成功，清除重试上下文
                    clearRetryContext(message.getMessageId());
                    return result;
                }
                
                // 处理失败，检查是否需要重试
                if (result.getNeedRetry() && shouldRetry(retryCount, lastException, retryPolicy)) {
                    retryCount++;
                    lastException = new RuntimeException(result.getErrorDetail());
                    
                    // 记录重试信息
                    recordRetryContext(message.getMessageId(), retryCount, retryPolicy, annotation);
                    
                    // 计算重试延迟
                    long retryDelay = retryPolicy.calculateDelay(retryCount);
                    
                    if (retryDelay > 0) {
                        log.info("消息处理失败，准备重试，消息ID：{}，重试次数：{}，延迟：{}ms", 
                            message.getMessageId(), retryCount, retryDelay);
                        
                        // 延迟重试
                        try {
                            Thread.sleep(retryDelay);
                        } catch (InterruptedException ie) {
                            Thread.currentThread().interrupt();
                            log.warn("重试延迟被中断，消息ID：{}", message.getMessageId());
                            break;
                        }
                        
                        log.info("开始重试，消息ID：{}，重试次数：{}", message.getMessageId(), retryCount);
                        continue;
                    }
                }
                
                // 不需要重试或重试次数已用完
                log.warn("消息处理失败，不再重试，消息ID：{}，重试次数：{}", message.getMessageId(), retryCount);
                break;
                
            } catch (Exception e) {
                retryCount++;
                lastException = e;
                
                log.error("消息处理异常，准备重试，消息ID：{}，重试次数：{}，异常：{}", 
                    message.getMessageId(), retryCount, e.getMessage());
                
                // 记录重试信息
                recordRetryContext(message.getMessageId(), retryCount, retryPolicy, annotation);
                
                // 检查是否应该继续重试
                if (!shouldRetry(retryCount, e, retryPolicy)) {
                    log.error("消息处理失败，不再重试，消息ID：{}，重试次数：{}", message.getMessageId(), retryCount);
                    break;
                }
                
                // 计算重试延迟
                long retryDelay = retryPolicy.calculateDelay(retryCount);
                
                if (retryDelay > 0) {
                    try {
                        Thread.sleep(retryDelay);
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        log.warn("重试延迟被中断，消息ID：{}", message.getMessageId());
                        break;
                    }
                }
            }
        }
        
        // 重试失败，发送到死信队列
        return sendToDeadLetter(message, "重试次数已用完", retryCount, lastException);
    }
    
    /**
     * 判断是否应该重试
     */
    private boolean shouldRetry(int retryCount, Exception exception, RetryPolicyImpl retryPolicy) {
        if (retryCount >= retryPolicy.getMaxRetries()) {
            return false;
        }
        
        // 可以根据异常类型判断是否应该重试
        if (exception != null) {
            String exceptionType = exception.getClass().getSimpleName();
            // 某些异常类型不应该重试，比如参数错误等
            if ("IllegalArgumentException".equals(exceptionType) || 
                "IllegalStateException".equals(exceptionType)) {
                return false;
            }
        }
        
        return true;
    }
    
    /**
     * 发送消息到死信队列
     */
    private MessageProcessResult sendToDeadLetter(Message message, String reason, int retryCount, Exception exception) {
        try {
            // 设置死信队列相关属性
            if (message.getHeaders() == null) {
                message.setHeaders(new ConcurrentHashMap<>());
            }
            
            message.getHeaders().put("deadLetterReason", reason);
            message.getHeaders().put("retryCount", retryCount);
            message.getHeaders().put("lastException", exception != null ? exception.getMessage() : "Unknown");
            message.getHeaders().put("deadLetterTime", System.currentTimeMillis());
            
            // 发送到死信队列
            com.wei.springbootstarterquickmq.model.MessageResult deadLetterResult = 
                quickMQTemplate.sendToDeadLetter(message, reason);
            
            if (deadLetterResult.getSuccess()) {
                log.info("消息已发送到死信队列，消息ID：{}，原因：{}", message.getMessageId(), reason);
                return MessageProcessResult.failure(message.getMessageId(), 
                    String.format("消息处理失败，已发送到死信队列，重试次数：%d，原因：%s", retryCount, reason));
            } else {
                log.error("发送到死信队列失败，消息ID：{}，原因：{}", message.getMessageId(), reason);
                return MessageProcessResult.failure(message.getMessageId(), 
                    String.format("消息处理失败，发送到死信队列也失败，重试次数：%d，原因：%s", retryCount, reason));
            }
            
        } catch (Exception e) {
            log.error("发送到死信队列异常，消息ID：{}，原因：{}", message.getMessageId(), reason, e);
            return MessageProcessResult.failure(message.getMessageId(), 
                String.format("消息处理失败，发送到死信队列异常，重试次数：%d，原因：%s，异常：%s", 
                    retryCount, reason, e.getMessage()));
        }
    }
    
    /**
     * 记录重试上下文
     */
    private void recordRetryContext(String messageId, int retryCount, RetryPolicyImpl retryPolicy, QuickMQListener annotation) {
        RetryContext context = new RetryContext(messageId, retryCount, retryPolicy, annotation);
        retryContexts.put(messageId, context);
        
        log.debug("记录重试上下文，消息ID：{}，重试次数：{}，策略：{}", 
            messageId, retryCount, retryPolicy.getStrategy());
    }
    
    /**
     * 清除重试上下文
     */
    private void clearRetryContext(String messageId) {
        retryContexts.remove(messageId);
        log.debug("清除重试上下文，消息ID：{}", messageId);
    }
    
    /**
     * 获取重试上下文
     */
    public RetryContext getRetryContext(String messageId) {
        return retryContexts.get(messageId);
    }
    
    /**
     * 获取所有重试上下文
     */
    public java.util.Map<String, RetryContext> getAllRetryContexts() {
        return new java.util.HashMap<>(retryContexts);
    }
    
    /**
     * 关闭资源
     */
    public void close() {
        try {
            if (scheduler != null) {
                scheduler.shutdown();
                if (!scheduler.awaitTermination(5, TimeUnit.SECONDS)) {
                    scheduler.shutdownNow();
                }
            }
            log.info("消息重试处理器资源已关闭");
        } catch (Exception e) {
            log.error("关闭消息重试处理器资源失败", e);
        }
    }
    
    /**
     * 重试上下文
     */
    public static class RetryContext {
        private final String messageId;
        private final int retryCount;
        private final RetryPolicyImpl retryPolicy;
        private final QuickMQListener annotation;
        private final long createTime;
        private long lastRetryTime;
        
        public RetryContext(String messageId, int retryCount, RetryPolicyImpl retryPolicy, QuickMQListener annotation) {
            this.messageId = messageId;
            this.retryCount = retryCount;
            this.retryPolicy = retryPolicy;
            this.annotation = annotation;
            this.createTime = System.currentTimeMillis();
            this.lastRetryTime = System.currentTimeMillis();
        }
        
        // Getters and Setters
        public String getMessageId() { return messageId; }
        public int getRetryCount() { return retryCount; }
        public RetryPolicyImpl getRetryPolicy() { return retryPolicy; }
        public QuickMQListener getAnnotation() { return annotation; }
        public long getCreateTime() { return createTime; }
        public long getLastRetryTime() { return lastRetryTime; }
        public void setLastRetryTime(long lastRetryTime) { this.lastRetryTime = lastRetryTime; }
        
        public long getAge() {
            return System.currentTimeMillis() - createTime;
        }
        
        public long getTimeSinceLastRetry() {
            return System.currentTimeMillis() - lastRetryTime;
        }
        
        public boolean isExpired(long expirationTime) {
            return getAge() > expirationTime;
        }
    }
} 