package com.wei.springbootstarterquickmq.annotation;

import java.lang.annotation.*;

/**
 * QuickMQ监听器注解
 * 用于标记消息监听方法
 * 
 * @author QuickMQ Team
 * @since 1.0.0
 */
@Target({ElementType.METHOD, ElementType.TYPE})
@Retention(RetentionPolicy.RUNTIME)
@Documented
public @interface QuickMQListener {
    
    /**
     * 队列名称
     * 支持SpEL表达式
     */
    String[] queues() default {};
    
    /**
     * 主题名称
     * 支持SpEL表达式
     */
    String[] topics() default {};
    
    /**
     * 路由键
     * 支持SpEL表达式
     */
    String[] routingKeys() default {};
    
    /**
     * 消息类型
     */
    String[] messageTypes() default {};
    
    /**
     * 消费者组
     */
    String group() default "";
    
    /**
     * 并发消费者数量
     */
    int concurrency() default 1;
    
    /**
     * 最大并发消费者数量
     */
    int maxConcurrency() default 1;
    
    /**
     * 是否自动启动
     */
    boolean autoStartup() default true;
    
    /**
     * 优先级
     * 数值越小优先级越高
     */
    int priority() default 0;
    
    /**
     * 是否顺序消费
     */
    boolean ordered() default false;
    
    /**
     * 批量消费大小
     */
    int batchSize() default 1;
    
    /**
     * 批量消费超时时间（毫秒）
     */
    long batchTimeout() default 1000L;
    
    /**
     * 重试次数
     */
    int maxRetries() default 3;
    
    /**
     * 重试延迟（毫秒）
     */
    long retryDelay() default 1000L;
    
    /**
     * 重试延迟倍数
     */
    double retryMultiplier() default 2.0;
    
    /**
     * 最大重试延迟（毫秒）
     */
    long maxRetryDelay() default 60000L;
    
    /**
     * 是否持久化
     */
    boolean persistent() default true;
    
    /**
     * 是否自动确认
     */
    boolean autoAck() default true;
    
    /**
     * 预取数量
     */
    int prefetchCount() default 1;
    
    /**
     * 是否独占消费
     */
    boolean exclusive() default false;
    
    /**
     * 消费者标签
     */
    String consumerTag() default "";
    
    /**
     * 是否启用死信队列
     */
    boolean enableDeadLetter() default false;
    
    /**
     * 死信队列名称
     */
    String deadLetterQueue() default "";
    
    /**
     * 死信路由键
     */
    String deadLetterRoutingKey() default "";
    
    /**
     * 是否启用延迟队列
     */
    boolean enableDelay() default false;
    
    /**
     * 延迟队列名称
     */
    String delayQueue() default "";
    
    /**
     * 延迟路由键
     */
    String delayRoutingKey() default "";
    
    /**
     * 是否启用优先级队列
     */
    boolean enablePriority() default false;
    
    /**
     * 最大优先级
     */
    int maxPriority() default 10;
    
    /**
     * 是否启用TTL
     */
    boolean enableTTL() default false;
    
    /**
     * TTL时间（毫秒）
     */
    long ttl() default 0L;
    
    /**
     * 是否启用消息去重
     */
    boolean enableDeduplication() default false;
    
    /**
     * 去重键字段
     */
    String deduplicationKey() default "";
    
    /**
     * 去重窗口时间（毫秒）
     */
    long deduplicationWindow() default 60000L;
    
    /**
     * 是否启用消息压缩
     */
    boolean enableCompression() default false;
    
    /**
     * 压缩类型
     */
    String compressionType() default "GZIP";
    
    /**
     * 是否启用消息加密
     */
    boolean enableEncryption() default false;
    
    /**
     * 加密类型
     */
    String encryptionType() default "AES";
    
    /**
     * 是否启用消息签名
     */
    boolean enableSignature() default false;
    
    /**
     * 签名算法
     */
    String signatureAlgorithm() default "SHA256";
    
    /**
     * 是否启用消息追踪
     */
    boolean enableTracing() default false;
    
    /**
     * 追踪键
     */
    String tracingKey() default "";
    
    /**
     * 是否启用消息监控
     */
    boolean enableMonitoring() default false;
    
    /**
     * 监控指标名称
     */
    String monitoringMetric() default "";
    
    /**
     * 是否启用消息日志
     */
    boolean enableLogging() default true;
    
    /**
     * 日志级别
     */
    String logLevel() default "INFO";
    
    /**
     * 是否启用消息统计
     */
    boolean enableStatistics() default false;
    
    /**
     * 统计间隔（毫秒）
     */
    long statisticsInterval() default 60000L;
} 