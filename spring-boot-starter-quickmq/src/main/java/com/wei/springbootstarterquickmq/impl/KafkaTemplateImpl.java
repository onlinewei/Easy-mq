package com.wei.springbootstarterquickmq.impl;

import com.wei.springbootstarterquickmq.config.QuickMQProperties.Kafka;
import com.wei.springbootstarterquickmq.core.QuickMQTemplate;
import com.wei.springbootstarterquickmq.model.Message;
import com.wei.springbootstarterquickmq.model.MessageResult;
import com.wei.springbootstarterquickmq.retry.RetryPolicyImpl;
import com.wei.springbootstarterquickmq.statistics.MQStatisticsImpl;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.util.concurrent.ListenableFuture;

import java.time.LocalDateTime;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Kafka模板实现
 * 
 * @author QuickMQ Team
 * @since 1.0.0
 */
@Slf4j
public class KafkaTemplateImpl implements QuickMQTemplate {
    
    private final Kafka config;
    private final org.springframework.kafka.core.KafkaTemplate<String, String> springKafkaTemplate;
    private final KafkaProducer<String, String> producer;
    private final ObjectMapper objectMapper;
    private final ScheduledExecutorService scheduler;
    private final ConcurrentHashMap<String, Object> listeners;
    private final MQStatisticsImpl statistics;
    private final RetryPolicyImpl defaultRetryPolicy;
    
    public KafkaTemplateImpl(Kafka config) {
        this.config = config;
        this.objectMapper = new ObjectMapper();
        this.scheduler = Executors.newScheduledThreadPool(2);
        this.listeners = new ConcurrentHashMap<>();
        this.statistics = new MQStatisticsImpl();
        this.defaultRetryPolicy = RetryPolicyImpl.exponentialBackoff(3, 1000, 2.0, 30000);
        
        // 创建Kafka配置
        Properties props = createKafkaProperties();
        
        // 创建KafkaProducer
        this.producer = new KafkaProducer<>(props);
        
        // 创建Spring KafkaTemplate
        Map<String, Object> configMap = new HashMap<>();
        props.forEach((key, value) -> configMap.put(key.toString(), value));
        
        DefaultKafkaProducerFactory<String, String> producerFactory = 
            new DefaultKafkaProducerFactory<>(configMap);
        this.springKafkaTemplate = new org.springframework.kafka.core.KafkaTemplate<>(producerFactory);
        
        // 启动统计收集
        startStatisticsCollection();
        
        log.info("Kafka模板初始化完成，引导服务器：{}", config.getBootstrapServers());
    }
    
    @Override
    public MessageResult send(Message message) {
        long startTime = System.currentTimeMillis();
        try {
            if (message.getMessageId() == null) {
                message.setMessageId(UUID.randomUUID().toString());
            }
            
            String topic = message.getTopic();
            if (topic == null) {
                topic = "default.topic";
            }
            
            // 转换消息
            String messageJson = objectMapper.writeValueAsString(message);
            
            // 发送消息
            ProducerRecord<String, String> record = new ProducerRecord<>(
                topic, 
                message.getMessageId(), 
                messageJson
            );
            
            // 设置消息头
            if (message.getHeaders() != null) {
                message.getHeaders().forEach((key, value) -> {
                    if (value != null) {
                        record.headers().add(key, value.toString().getBytes());
                    }
                });
            }
            
            // 发送消息
            RecordMetadata metadata = producer.send(record).get();
            
            // 记录统计信息
            long endTime = System.currentTimeMillis();
            statistics.recordMessageSent(true);
            statistics.recordResponseTime(endTime - startTime);
            statistics.recordTopicMessage(topic, true);
            
            MessageResult result = MessageResult.success(message.getMessageId());
            result.setMessage(String.format("消息发送成功，分区：%d，偏移量：%d", 
                metadata.partition(), metadata.offset()));
            return result;
                    
        } catch (Exception e) {
            long endTime = System.currentTimeMillis();
            statistics.recordMessageSent(false);
            statistics.recordResponseTime(endTime - startTime);
            statistics.recordTopicMessage(message.getTopic(), false);
            statistics.recordError("KAFKA_SEND_FAILED", null, message.getTopic());
            
            log.error("Kafka消息发送失败，消息ID：{}，主题：{}", message.getMessageId(), message.getTopic(), e);
            return MessageResult.failure(message.getMessageId(), "Kafka消息发送失败：" + e.getMessage());
        }
    }
    
    @Override
    public MessageResult send(String queue, Message message) {
        // Kafka使用主题，将队列名作为主题名
        message.setTopic(queue);
        return send(message);
    }
    
    @Override
    public MessageResult sendToTopic(String topic, Message message) {
        message.setTopic(topic);
        return send(message);
    }
    
    @Override
    public MessageResult sendDelay(Message message, long delayMillis) {
        // Kafka本身不支持延迟消息，需要实现延迟逻辑
        try {
            // 创建延迟主题
            String delayTopic = "delay." + message.getTopic();
            
            // 设置延迟时间
            message.setDelayMillis(delayMillis);
            message.setExpirationTime(LocalDateTime.now().plus(delayMillis, java.time.temporal.ChronoUnit.MILLIS));
            
            // 发送到延迟主题
            return sendToTopic(delayTopic, message);
            
        } catch (Exception e) {
            log.error("Kafka延迟消息发送失败，消息ID：{}", message.getMessageId(), e);
            return MessageResult.failure(message.getMessageId(), "延迟消息发送失败：" + e.getMessage());
        }
    }
    
    @Override
    public MessageResult sendDelay(String queue, Message message, long delayMillis) {
        message.setQueue(queue);
        return sendDelay(message, delayMillis);
    }
    
    @Override
    public MessageResult sendBatch(List<Message> messages) {
        long startTime = System.currentTimeMillis();
        try {
            int totalCount = messages.size();
            int successCount = 0;
            int failureCount = 0;
            
            for (Message message : messages) {
                MessageResult result = send(message);
                if (result.getSuccess()) {
                    successCount++;
                } else {
                    failureCount++;
                }
            }
            
            // 记录统计信息
            long responseTime = System.currentTimeMillis() - startTime;
            statistics.recordResponseTime(responseTime);
            
            log.info("Kafka批量消息发送完成，总数：{}，成功：{}，失败：{}", totalCount, successCount, failureCount);
            return MessageResult.batchSuccess(totalCount, successCount, failureCount);
            
        } catch (Exception e) {
            // 记录统计信息
            long responseTime = System.currentTimeMillis() - startTime;
            statistics.recordResponseTime(responseTime);
            statistics.recordError("KAFKA_BATCH_SEND_FAILED", null, null);
            
            log.error("Kafka批量消息发送失败", e);
            return MessageResult.failure(null, "批量发送失败：" + e.getMessage());
        }
    }
    
    @Override
    public CompletableFuture<MessageResult> sendAsync(Message message) {
        return CompletableFuture.supplyAsync(() -> send(message), scheduler);
    }
    
    @Override
    public CompletableFuture<MessageResult> sendAsync(String destination, Message message) {
        // 根据destination是否包含"."来判断是队列还是主题
        if (destination.contains(".")) {
            message.setTopic(destination);
        } else {
            message.setQueue(destination);
        }
        return sendAsync(message);
    }
    
    @Override
    public MessageResult sendWithPriority(Message message, int priority) {
        // Kafka本身不支持优先级，通过消息头实现
        message.setPriority(priority);
        if (message.getHeaders() == null) {
            message.setHeaders(new ConcurrentHashMap<>());
        }
        message.getHeaders().put("priority", priority);
        return send(message);
    }
    
    @Override
    public MessageResult sendWithTTL(Message message, long ttlMillis) {
                    message.setExpirationTime(LocalDateTime.now().plus(ttlMillis, java.time.temporal.ChronoUnit.MILLIS));
        if (message.getHeaders() == null) {
            message.setHeaders(new ConcurrentHashMap<>());
        }
        message.getHeaders().put("ttl", ttlMillis);
        return send(message);
    }
    
    @Override
    public MessageResult sendWithTags(Message message, java.util.Map<String, String> tags) {
        message.setTags(tags);
        if (message.getHeaders() == null) {
            message.setHeaders(new ConcurrentHashMap<>());
        }
        tags.forEach((key, value) -> message.getHeaders().put("tag." + key, value));
        return send(message);
    }
    
    @Override
    public MessageResult sendWithHeaders(Message message, java.util.Map<String, Object> headers) {
        message.setHeaders(headers);
        return send(message);
    }
    
    @Override
    public MessageResult sendInTransaction(List<Message> messages) {
        return sendInTransaction(messages, true);
    }
    
    @Override
    public MessageResult sendInTransaction(List<Message> messages, boolean rollbackOnError) {
        try {
            // Kafka事务支持
            springKafkaTemplate.executeInTransaction(operations -> {
                int totalCount = messages.size();
                int successCount = 0;
                
                for (Message message : messages) {
                    try {
                        MessageResult result = send(message);
                        if (result.getSuccess()) {
                            successCount++;
                        } else if (rollbackOnError) {
                            throw new RuntimeException("消息发送失败，触发事务回滚：" + result.getMessage());
                        }
                    } catch (Exception e) {
                        if (rollbackOnError) {
                            throw new RuntimeException("消息发送异常，触发事务回滚", e);
                        }
                    }
                }
                
                log.info("Kafka事务消息发送完成，总数：{}，成功：{}", totalCount, successCount);
                return successCount;
            });
            
            return MessageResult.success("事务执行成功");
            
        } catch (Exception e) {
            log.error("Kafka事务消息发送失败", e);
            return MessageResult.failure(null, "事务执行失败：" + e.getMessage());
        }
    }
    
    @Override
    public MessageResult sendToDeadLetter(Message message, String reason) {
        return sendToDeadLetter(message, reason, defaultRetryPolicy);
    }
    
    @Override
    public MessageResult sendToDeadLetter(Message message, String reason, int retryCount) {
        RetryPolicyImpl retryPolicy = RetryPolicyImpl.fixedDelay(retryCount, 1000);
        return sendToDeadLetter(message, reason, retryPolicy);
    }
    
    @Override
    public MessageResult sendToDeadLetter(Message message, String reason, int retryCount, long retryDelay) {
        RetryPolicyImpl retryPolicy = RetryPolicyImpl.fixedDelay(retryCount, retryDelay);
        return sendToDeadLetter(message, reason, retryPolicy);
    }
    
    @Override
    public MessageResult sendToDeadLetter(Message message, String reason, int retryCount, long baseDelay, double multiplier) {
        RetryPolicyImpl retryPolicy = RetryPolicyImpl.exponentialBackoff(retryCount, baseDelay, multiplier, 60000);
        return sendToDeadLetter(message, reason, retryPolicy);
    }
    
    @Override
    public MessageResult sendToDeadLetter(Message message, String reason, int retryCount, long baseDelay, double multiplier, long maxDelay) {
        RetryPolicyImpl retryPolicy = RetryPolicyImpl.exponentialBackoff(retryCount, baseDelay, multiplier, maxDelay);
        return sendToDeadLetter(message, reason, retryPolicy);
    }
    
    @Override
    public MessageResult sendToDeadLetter(Message message, String reason, RetryPolicy retryPolicy) {
        try {
            // 设置死信主题
            String deadLetterTopic = "dead.letter." + (message.getTopic() != null ? message.getTopic() : "default");
            
            message.setTopic(deadLetterTopic);
            if (message.getHeaders() == null) {
                message.setHeaders(new ConcurrentHashMap<>());
            }
            message.getHeaders().put("dead_letter_reason", reason);
            message.getHeaders().put("original_topic", message.getTopic());
            message.getHeaders().put("retry_policy", retryPolicy.getStrategy());
            
            // 发送到死信主题
            MessageResult result = send(message);
            
            if (result.getSuccess()) {
                log.info("消息已发送到死信主题：{}，原因：{}", deadLetterTopic, reason);
            }
            
            return result;
            
        } catch (Exception e) {
            log.error("发送到死信主题失败，消息ID：{}，原因：{}", message.getMessageId(), reason, e);
            return MessageResult.failure(message.getMessageId(), "死信主题发送失败：" + e.getMessage());
        }
    }
    
    @Override
    public String getMQType() {
        return "Kafka";
    }
    
    @Override
    public MQStatus getStatus() {
        try {
            // 检查Kafka连接状态
            if (producer != null) {
                return MQStatus.CONNECTED;
            }
            return MQStatus.DISCONNECTED;
        } catch (Exception e) {
            return MQStatus.ERROR;
        }
    }
    
    @Override
    public boolean isHealthy() {
        return getStatus() == MQStatus.CONNECTED;
    }
    
    @Override
    public MQStatistics getStatistics() {
        return statistics;
    }
    
    /**
     * 创建Kafka配置
     */
    private Properties createKafkaProperties() {
        Properties props = new Properties();
        
        // 基本配置
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, config.getBootstrapServers());
        props.put(ProducerConfig.CLIENT_ID_CONFIG, config.getClientId());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        
        // 确认机制
        props.put(ProducerConfig.ACKS_CONFIG, config.getAcks());
        
        // 幂等性
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, config.isEnableIdempotence());
        
        // 压缩
        props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, config.getCompressionType());
        
        // 重试配置
        props.put(ProducerConfig.RETRIES_CONFIG, 3);
        props.put(ProducerConfig.RETRY_BACKOFF_MS_CONFIG, 1000);
        
        // 批处理配置
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, 16384);
        props.put(ProducerConfig.LINGER_MS_CONFIG, 1);
        props.put(ProducerConfig.BUFFER_MEMORY_CONFIG, 33554432);
        
        // 超时配置
        props.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 30000);
        props.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 120000);
        
        return props;
    }
    
    /**
     * 启动统计收集
     */
    private void startStatisticsCollection() {
        // 定期更新连接统计
        scheduler.scheduleAtFixedRate(() -> {
            try {
                // Kafka连接状态检查
                if (producer != null) {
                    statistics.recordConnectionChange(1, 1);
                }
            } catch (Exception e) {
                log.debug("更新Kafka连接统计失败", e);
            }
        }, 0, 30, TimeUnit.SECONDS);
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
            
            if (producer != null) {
                producer.close();
            }
            
            log.info("Kafka模板资源已关闭");
            
        } catch (Exception e) {
            log.error("关闭Kafka模板资源失败", e);
        }
    }
} 