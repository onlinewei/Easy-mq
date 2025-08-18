package com.wei.springbootstarterquickmq.retry;

import com.wei.springbootstarterquickmq.core.QuickMQTemplate;
import lombok.Data;

/**
 * 重试策略实现类
 * 
 * @author QuickMQ Team
 * @since 1.0.0
 */
@Data
public class RetryPolicyImpl implements QuickMQTemplate.RetryPolicy {
    
    private final int maxRetries;
    private final long baseDelay;
    private final double multiplier;
    private final long maxDelay;
    private final boolean exponentialBackoff;
    private final String strategy;
    
    public RetryPolicyImpl(int maxRetries, long baseDelay, double multiplier, long maxDelay, 
                          boolean exponentialBackoff, String strategy) {
        this.maxRetries = maxRetries;
        this.baseDelay = baseDelay;
        this.multiplier = multiplier;
        this.maxDelay = maxDelay;
        this.exponentialBackoff = exponentialBackoff;
        this.strategy = strategy;
    }
    
    /**
     * 创建固定延迟重试策略
     */
    public static RetryPolicyImpl fixedDelay(int maxRetries, long delay) {
        return new RetryPolicyImpl(maxRetries, delay, 1.0, delay, false, "FIXED");
    }
    
    /**
     * 创建指数退避重试策略
     */
    public static RetryPolicyImpl exponentialBackoff(int maxRetries, long baseDelay, double multiplier, long maxDelay) {
        return new RetryPolicyImpl(maxRetries, baseDelay, multiplier, maxDelay, true, "EXPONENTIAL");
    }
    
    /**
     * 创建随机重试策略
     */
    public static RetryPolicyImpl random(int maxRetries, long minDelay, long maxDelay) {
        return new RetryPolicyImpl(maxRetries, minDelay, 1.0, maxDelay, false, "RANDOM");
    }
    
    /**
     * 创建线性增长重试策略
     */
    public static RetryPolicyImpl linear(int maxRetries, long baseDelay, long increment) {
        return new RetryPolicyImpl(maxRetries, baseDelay, 1.0, baseDelay + (maxRetries - 1) * increment, false, "LINEAR");
    }
    
    /**
     * 计算重试延迟
     */
    public long calculateDelay(int retryCount) {
        if (retryCount <= 0 || retryCount > maxRetries) {
            return 0;
        }
        
        long delay;
        
        switch (strategy.toUpperCase()) {
            case "FIXED":
                delay = baseDelay;
                break;
                
            case "EXPONENTIAL":
                if (exponentialBackoff) {
                    delay = (long) (baseDelay * Math.pow(multiplier, retryCount - 1));
                } else {
                    delay = baseDelay;
                }
                break;
                
            case "RANDOM":
                delay = baseDelay + (long) (Math.random() * (maxDelay - baseDelay));
                break;
                
            case "LINEAR":
                delay = baseDelay + (retryCount - 1) * (long) multiplier;
                break;
                
            default:
                delay = baseDelay;
                break;
        }
        
        // 确保不超过最大延迟
        return Math.min(delay, maxDelay);
    }
    
    /**
     * 是否应该重试
     */
    public boolean shouldRetry(int retryCount, Exception exception) {
        if (retryCount >= maxRetries) {
            return false;
        }
        
        // 根据异常类型判断是否应该重试
        return isRetryableException(exception);
    }
    
    /**
     * 判断异常是否可重试
     */
    private boolean isRetryableException(Exception exception) {
        if (exception == null) {
            return false;
        }
        
        String message = exception.getMessage();
        if (message == null) {
            return false;
        }
        
        // 可重试的异常关键词
        String[] retryableKeywords = {
            "timeout", "超时", "time out",
            "connection", "连接", "connect",
            "network", "网络", "network error",
            "temporary", "临时", "temporary error",
            "unavailable", "不可用", "service unavailable",
            "busy", "忙", "busy error",
            "rate limit", "限流", "rate limited",
            "throttle", "节流", "throttled"
        };
        
        String lowerMessage = message.toLowerCase();
        for (String keyword : retryableKeywords) {
            if (lowerMessage.contains(keyword.toLowerCase())) {
                return true;
            }
        }
        
        // 不可重试的异常关键词
        String[] nonRetryableKeywords = {
            "invalid", "无效", "invalid parameter",
            "not found", "未找到", "not found",
            "permission", "权限", "permission denied",
            "authentication", "认证", "authentication failed",
            "authorization", "授权", "authorization failed",
            "business", "业务", "business error",
            "logic", "逻辑", "logic error"
        };
        
        for (String keyword : nonRetryableKeywords) {
            if (lowerMessage.contains(keyword.toLowerCase())) {
                return false;
            }
        }
        
        // 默认可重试
        return true;
    }
    
    /**
     * 获取重试策略类型
     */
    @Override
    public String getStrategy() {
        return strategy;
    }
    
    /**
     * 获取策略描述
     */
    public String getDescription() {
        return String.format("重试策略[%s]: 最大重试次数=%d, 基础延迟=%dms, 倍数=%.2f, 最大延迟=%dms, 指数退避=%s", 
            strategy, maxRetries, baseDelay, multiplier, maxDelay, exponentialBackoff);
    }
} 