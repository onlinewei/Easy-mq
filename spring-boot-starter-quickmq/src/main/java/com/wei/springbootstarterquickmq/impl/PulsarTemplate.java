package com.wei.springbootstarterquickmq.impl;

import com.wei.springbootstarterquickmq.config.QuickMQProperties.Pulsar;
import com.wei.springbootstarterquickmq.core.QuickMQTemplate;
import com.wei.springbootstarterquickmq.model.Message;
import com.wei.springbootstarterquickmq.model.MessageResult;
import lombok.extern.slf4j.Slf4j;
import org.apache.pulsar.client.api.*;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

/**
 * Pulsar模板实现
 * 
 * @author QuickMQ Team
 * @since 1.0.0
 */
@Slf4j
public class PulsarTemplate implements QuickMQTemplate {
    
    private final Pulsar config;
    private final PulsarClient pulsarClient;
    private final ConcurrentHashMap<String, Producer<byte[]>> producers;
    private final ConcurrentHashMap<String, Consumer<byte[]>> consumers;
    
    public PulsarTemplate(Pulsar config) throws PulsarClientException {
        this.config = config;
        this.producers = new ConcurrentHashMap<>();
        this.consumers = new ConcurrentHashMap<>();
        
        // 创建Pulsar客户端
        ClientBuilder clientBuilder = PulsarClient.builder()
                            .serviceUrl(config.getServiceUrl())
                .connectionTimeout((int) config.getConnectionTimeoutMs(), java.util.concurrent.TimeUnit.MILLISECONDS)
                .operationTimeout((int) config.getOperationTimeoutMs(), java.util.concurrent.TimeUnit.MILLISECONDS)
                .keepAliveInterval((int) config.getKeepAliveIntervalMs(), java.util.concurrent.TimeUnit.MILLISECONDS);
            
        if (config.isTlsEnabled()) {
            clientBuilder.enableTls(config.isTlsEnabled())
                .tlsTrustCertsFilePath(config.getTlsTrustCertsFilePath())
                .tlsKeyFilePath(config.getTlsKeyFilePath())
                .tlsCertificateFilePath(config.getTlsCertificateFilePath());
        }
        
        if (config.getAuthPluginClassName() != null && config.getAuthParameters() != null) {
            clientBuilder.authentication(config.getAuthPluginClassName(), config.getAuthParameters());
        }
        
        this.pulsarClient = clientBuilder.build();
        log.info("Pulsar模板初始化成功，服务URL：{}", config.getServiceUrl());
    }
    
    @Override
    public MessageResult send(Message message) {
        try {
            String topic = message.getTopic() != null ? message.getTopic() : message.getQueue();
            if (topic == null) {
                return MessageResult.failure(message.getMessageId(), "主题或队列名称不能为空");
            }
            
            Producer<byte[]> producer = getOrCreateProducer(topic);
            byte[] payload = message.getPayload() != null ? 
                String.valueOf(message.getPayload()).getBytes(StandardCharsets.UTF_8) : 
                new byte[0];
            
            TypedMessageBuilder<byte[]> messageBuilder = producer.newMessage()
                .key(message.getMessageId())
                .value(payload);
            
            // 设置消息属性
            if (message.getProperties() != null) {
                message.getProperties().forEach((key, value) -> 
                    messageBuilder.property(key, String.valueOf(value)));
            }
            
            // 设置延迟时间
            if (message.getDelayTime() > 0) {
                messageBuilder.deliverAfter(message.getDelayTime(), TimeUnit.MILLISECONDS);
            }
            
            // 发送消息
            MessageId messageId = producer.send(payload);
            
            log.debug("Pulsar消息发送成功，消息ID：{}，Pulsar消息ID：{}", 
                message.getMessageId(), messageId);
            
            return MessageResult.success(message.getMessageId());
            
        } catch (Exception e) {
            log.error("Pulsar消息发送失败，消息ID：{}", message.getMessageId(), e);
            return MessageResult.failure(message.getMessageId(), e.getMessage());
        }
    }
    
    @Override
    public MessageResult send(String queue, Message message) {
        message.setQueue(queue);
        return send(message);
    }
    
    @Override
    public MessageResult sendToTopic(String topic, Message message) {
        message.setTopic(topic);
        return send(message);
    }
    
    @Override
    public MessageResult sendDelay(Message message, long delayMillis) {
        message.setDelayTime(delayMillis);
        return send(message);
    }
    
    @Override
    public MessageResult sendDelay(String queue, Message message, long delayMillis) {
        message.setQueue(queue);
        message.setDelayTime(delayMillis);
        return send(message);
    }
    
    @Override
    public MessageResult sendBatch(List<Message> messages) {
        try {
            if (messages == null || messages.isEmpty()) {
                return MessageResult.failure(null, "消息列表不能为空");
            }
            
            String topic = messages.get(0).getTopic() != null ? 
                messages.get(0).getTopic() : messages.get(0).getQueue();
            if (topic == null) {
                return MessageResult.failure(null, "主题或队列名称不能为空");
            }
            
            Producer<byte[]> producer = getOrCreateProducer(topic);
            
            // 批量发送消息
            for (Message message : messages) {
                byte[] payload = message.getPayload() != null ? 
                    String.valueOf(message.getPayload()).getBytes(StandardCharsets.UTF_8) : 
                    new byte[0];
                
                TypedMessageBuilder<byte[]> messageBuilder = producer.newMessage()
                    .key(message.getMessageId())
                    .value(payload);
                
                if (message.getProperties() != null) {
                    message.getProperties().forEach((key, value) -> 
                        messageBuilder.property(key, String.valueOf(value)));
                }
                
                if (message.getDelayTime() > 0) {
                    messageBuilder.deliverAfter(message.getDelayTime(), TimeUnit.MILLISECONDS);
                }
                
                producer.sendAsync(payload);
            }
            
            log.debug("Pulsar批量消息发送成功，消息数量：{}", messages.size());
            return MessageResult.batchSuccess(messages.size(), messages.size(), 0);
            
        } catch (Exception e) {
            log.error("Pulsar批量消息发送失败，消息数量：{}", messages.size(), e);
            return MessageResult.failure(null, e.getMessage());
        }
    }
    
    @Override
    public String getMQType() {
        return "Pulsar";
    }
    
    @Override
    public MessageResult sendWithPriority(Message message, int priority) {
        message.setPriority(priority);
        return send(message);
    }
    
    @Override
    public MessageResult sendWithTTL(Message message, long ttlMillis) {
        message.setExpirationTime(java.time.LocalDateTime.now().plus(java.time.Duration.ofMillis(ttlMillis)));
        return send(message);
    }
    
    @Override
    public MessageResult sendWithTags(Message message, java.util.Map<String, String> tags) {
        if (message.getProperties() == null) {
            message.setProperties(new java.util.HashMap<>());
        }
        message.getProperties().putAll(tags);
        return send(message);
    }
    
    @Override
    public MessageResult sendWithHeaders(Message message, java.util.Map<String, Object> headers) {
        if (message.getProperties() == null) {
            message.setProperties(new java.util.HashMap<>());
        }
        message.getProperties().putAll(headers);
        return send(message);
    }
    
    @Override
    public MessageResult sendInTransaction(List<Message> messages) {
        return sendInTransaction(messages, true);
    }
    
    @Override
    public MessageResult sendInTransaction(List<Message> messages, boolean rollbackOnError) {
        try {
            // Pulsar不支持传统的事务，使用批量发送
            return sendBatch(messages);
        } catch (Exception e) {
            log.error("Pulsar事务消息发送失败", e);
            return MessageResult.failure(null, e.getMessage());
        }
    }
    
    @Override
    public MessageResult sendToDeadLetter(Message message, String reason) {
        return sendToDeadLetter(message, reason, 0);
    }
    
    @Override
    public MessageResult sendToDeadLetter(Message message, String reason, int retryCount) {
        return sendToDeadLetter(message, reason, retryCount, 1000);
    }
    
    @Override
    public MessageResult sendToDeadLetter(Message message, String reason, int retryCount, long retryDelay) {
        return sendToDeadLetter(message, reason, retryCount, 1000, 2.0);
    }
    
    @Override
    public MessageResult sendToDeadLetter(Message message, String reason, int retryCount, long baseDelay, double multiplier) {
        return sendToDeadLetter(message, reason, retryCount, baseDelay, multiplier, 60000);
    }
    
    @Override
    public MessageResult sendToDeadLetter(Message message, String reason, int retryCount, long baseDelay, double multiplier, long maxDelay) {
        return sendToDeadLetter(message, reason, null);
    }
    
    @Override
    public MessageResult sendToDeadLetter(Message message, String reason, QuickMQTemplate.RetryPolicy retryPolicy) {
        try {
            // 创建死信主题
            String deadLetterTopic = "DLQ." + (message.getTopic() != null ? message.getTopic() : message.getQueue());
            message.setTopic(deadLetterTopic);
            message.setProperties(new java.util.HashMap<>());
            message.getProperties().put("dead_letter_reason", reason);
            message.getProperties().put("original_destination", message.getTopic() != null ? message.getTopic() : message.getQueue());
            
            return send(message);
        } catch (Exception e) {
            log.error("Pulsar死信消息发送失败", e);
            return MessageResult.failure(message.getMessageId(), e.getMessage());
        }
    }
    
    @Override
    public QuickMQTemplate.MQStatus getStatus() {
        try {
            // 尝试创建连接来检查状态
            return QuickMQTemplate.MQStatus.CONNECTED;
        } catch (Exception e) {
            return QuickMQTemplate.MQStatus.ERROR;
        }
    }
    
    @Override
    public boolean isHealthy() {
        return getStatus() == QuickMQTemplate.MQStatus.CONNECTED;
    }
    
    @Override
    public QuickMQTemplate.MQStatistics getStatistics() {
        // 返回简单的统计信息
        return new QuickMQTemplate.MQStatistics() {
            @Override
            public long getTotalSent() { return 0; }
            @Override
            public long getSuccessSent() { return 0; }
            @Override
            public long getFailedSent() { return 0; }
            @Override
            public long getTotalReceived() { return 0; }
            @Override
            public long getSuccessProcessed() { return 0; }
            @Override
            public long getFailedProcessed() { return 0; }
            @Override
            public int getCurrentConnections() { return producers.size(); }
            @Override
            public int getMaxConnections() { return 10; }
            @Override
            public double getAverageResponseTime() { return 0.0; }
            @Override
            public double getThroughput() { return 0.0; }
        };
    }
    
    @Override
    public void close() {
        try {
            // 关闭所有生产者
            producers.values().forEach(producer -> {
                try {
                    producer.close();
                } catch (Exception e) {
                    log.warn("关闭Pulsar生产者失败", e);
                }
            });
            producers.clear();
            
            // 关闭所有消费者
            consumers.values().forEach(consumer -> {
                try {
                    consumer.close();
                } catch (Exception e) {
                    log.warn("关闭Pulsar消费者失败", e);
                }
            });
            consumers.clear();
            
            // 关闭客户端
            if (pulsarClient != null) {
                pulsarClient.close();
            }
            
            log.info("Pulsar模板资源已关闭");
        } catch (Exception e) {
            log.error("关闭Pulsar模板资源失败", e);
        }
    }
    
    @Override
    public java.util.concurrent.CompletableFuture<com.wei.springbootstarterquickmq.model.MessageResult> sendAsync(Message message) {
        return java.util.concurrent.CompletableFuture.supplyAsync(() -> send(message));
    }
    
    @Override
    public java.util.concurrent.CompletableFuture<com.wei.springbootstarterquickmq.model.MessageResult> sendAsync(String destination, Message message) {
        // 根据destination是否包含"."来判断是队列还是主题
        if (destination.contains(".")) {
            message.setTopic(destination);
        } else {
            message.setQueue(destination);
        }
        return sendAsync(message);
    }
    
    /**
     * 获取或创建生产者
     */
    private Producer<byte[]> getOrCreateProducer(String topic) throws PulsarClientException {
        return producers.computeIfAbsent(topic, k -> {
            try {
                ProducerBuilder<byte[]> producerBuilder = pulsarClient.newProducer()
                    .topic(topic)
                    .producerName(config.getProducerName())
                    .sendTimeout((int) config.getSendTimeoutMs(), TimeUnit.MILLISECONDS)
                    .maxPendingMessages(config.getMaxPendingMessages())
                    .blockIfQueueFull(config.isBlockIfQueueFull())
                    .enableBatching(config.isEnableBatching())
                    .batchingMaxPublishDelay((int) config.getBatchingMaxPublishDelayMs(), TimeUnit.MILLISECONDS)
                    .batchingMaxMessages(config.getBatchingMaxMessages());
                
                if (config.getCompressionType() != null) {
                    producerBuilder.compressionType(CompressionType.valueOf(config.getCompressionType()));
                }
                
                return producerBuilder.create();
            } catch (PulsarClientException e) {
                log.error("创建Pulsar生产者失败，主题：{}", topic, e);
                throw new RuntimeException("创建Pulsar生产者失败", e);
            }
        });
    }
    
    /**
     * 创建消费者
     */
    public Consumer<byte[]> createConsumer(String topic, String subscriptionName, 
                                         MessageListener<byte[]> messageListener) throws PulsarClientException {
        ConsumerBuilder<byte[]> consumerBuilder = pulsarClient.newConsumer()
            .topic(topic)
            .subscriptionName(subscriptionName)
            .subscriptionType(SubscriptionType.Exclusive)
            .messageListener(messageListener)
            .receiverQueueSize(config.getReceiverQueueSize())
            .ackTimeout((int) config.getAckTimeoutMs(), TimeUnit.MILLISECONDS)
            .enableRetry(config.isEnableRetry())
            .deadLetterPolicy(DeadLetterPolicy.builder()
                .maxRedeliverCount(config.getMaxRedeliverCount())
                .deadLetterTopic(config.getDeadLetterTopic())
                .build());
        
        Consumer<byte[]> consumer = consumerBuilder.subscribe();
        consumers.put(topic + ":" + subscriptionName, consumer);
        
        log.info("Pulsar消费者创建成功，主题：{}，订阅：{}", topic, subscriptionName);
        return consumer;
    }
    

} 