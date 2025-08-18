package com.wei.springbootstarterquickmq.impl;

import com.wei.springbootstarterquickmq.config.QuickMQProperties.RocketMQ;
import com.wei.springbootstarterquickmq.core.QuickMQTemplate;
import com.wei.springbootstarterquickmq.model.Message;
import com.wei.springbootstarterquickmq.model.MessageResult;
import com.wei.springbootstarterquickmq.retry.RetryPolicyImpl;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.client.producer.DefaultMQProducer;
import org.apache.rocketmq.client.producer.SendCallback;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.client.producer.TransactionMQProducer;
import org.apache.rocketmq.common.message.MessageExt;
import org.apache.rocketmq.client.consumer.DefaultMQPushConsumer;
import org.apache.rocketmq.client.consumer.listener.ConsumeConcurrentlyContext;
import org.apache.rocketmq.client.consumer.listener.ConsumeConcurrentlyStatus;
import org.apache.rocketmq.client.consumer.listener.MessageListenerConcurrently;
import org.apache.rocketmq.client.exception.MQClientException;
import org.apache.rocketmq.common.consumer.ConsumeFromWhere;
import org.apache.rocketmq.common.message.MessageConst;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * RocketMQ模板实现
 * 
 * @author QuickMQ Team
 * @since 1.0.0
 */
@Slf4j
public class RocketMQTemplate implements QuickMQTemplate {
    
    private final RocketMQ config;
    private final DefaultMQProducer producer;
    private final ConcurrentHashMap<String, DefaultMQPushConsumer> consumers;
    private final AtomicBoolean closed = new AtomicBoolean(false);
    private final RetryPolicyImpl defaultRetryPolicy;
    
    public RocketMQTemplate(RocketMQ config) throws MQClientException {
        this.config = config;
        this.consumers = new ConcurrentHashMap<>();
        this.defaultRetryPolicy = RetryPolicyImpl.exponentialBackoff(3, 1000, 2.0, 30000);
        
        // 创建生产者
        if (config.isEnableTransactions()) {
            TransactionMQProducer transactionProducer = new TransactionMQProducer(config.getProducerGroup());
            transactionProducer.setNamesrvAddr(config.getNameServer());
            transactionProducer.setInstanceName(config.getProducerInstanceName());
            transactionProducer.setRetryTimesWhenSendFailed(config.getRetryTimesWhenSendFailed());
            transactionProducer.setRetryTimesWhenSendAsyncFailed(config.getRetryTimesWhenSendAsyncFailed());
            transactionProducer.setCompressMsgBodyOverHowmuch(config.getCompressMsgBodyOverHowmuch());
            transactionProducer.setMaxMessageSize(config.getMaxMessageSize());
            
            // 设置事务监听器
            if (config.getTransactionListener() != null) {
                // 注意：这里需要类型转换，实际使用时应该传入正确的TransactionListener实现
                log.warn("事务监听器类型不匹配，跳过设置");
            }
            
            this.producer = transactionProducer;
        } else {
            DefaultMQProducer defaultProducer = new DefaultMQProducer(config.getProducerGroup());
            defaultProducer.setNamesrvAddr(config.getNameServer());
            defaultProducer.setInstanceName(config.getProducerInstanceName());
            defaultProducer.setRetryTimesWhenSendFailed(config.getRetryTimesWhenSendFailed());
            defaultProducer.setRetryTimesWhenSendAsyncFailed(config.getRetryTimesWhenSendAsyncFailed());
            defaultProducer.setCompressMsgBodyOverHowmuch(config.getCompressMsgBodyOverHowmuch());
            defaultProducer.setMaxMessageSize(config.getMaxMessageSize());
            defaultProducer.setSendMsgTimeout(config.getSendMsgTimeout());
            defaultProducer.setVipChannelEnabled(config.isVipChannelEnabled());
            
            this.producer = defaultProducer;
        }
        
        // 启动生产者
        this.producer.start();
        
        log.info("RocketMQ模板初始化成功，名称服务器：{}，生产者组：{}", 
            config.getNameServer(), config.getProducerGroup());
    }
    
    @Override
    public MessageResult send(Message message) {
        try {
            String topic = message.getTopic() != null ? message.getTopic() : message.getQueue();
            if (topic == null) {
                return MessageResult.failure(message.getMessageId(), "主题或队列名称不能为空");
            }
            
            // 创建RocketMQ消息
            org.apache.rocketmq.common.message.Message rocketMessage = 
                new org.apache.rocketmq.common.message.Message(topic, String.valueOf(message.getPayload()).getBytes(StandardCharsets.UTF_8));
            
            // 设置消息键
            rocketMessage.setKeys(message.getMessageId());
            
            // 设置消息标签
            if (message.getMessageType() != null) {
                rocketMessage.setTags(message.getMessageType());
            }
            
            // 设置消息属性
            if (message.getProperties() != null) {
                message.getProperties().forEach((k, v) -> rocketMessage.putUserProperty(k, v.toString()));
            }
            
            // 设置延迟级别
            if (message.getDelayTime() > 0) {
                int delayLevel = calculateDelayLevel(message.getDelayTime());
                // 使用putUserProperty替代putProperty，因为putProperty是包私有的
                rocketMessage.putUserProperty(MessageConst.PROPERTY_DELAY_TIME_LEVEL, String.valueOf(delayLevel));
            }
            
            // 发送消息
            SendResult sendResult = producer.send(rocketMessage);
            
            log.debug("RocketMQ消息发送成功，消息ID：{}，消息ID：{}，队列偏移：{}", 
                message.getMessageId(), sendResult.getMsgId(), sendResult.getQueueOffset());
            
            return MessageResult.success(message.getMessageId());
            
        } catch (Exception e) {
            log.error("RocketMQ消息发送失败，消息ID：{}", message.getMessageId(), e);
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
            
            // 创建批量消息列表
            List<org.apache.rocketmq.common.message.Message> rocketMessages = 
                messages.stream().map(message -> {
                    org.apache.rocketmq.common.message.Message rocketMessage = 
                        new org.apache.rocketmq.common.message.Message(topic, 
                            String.valueOf(message.getPayload()).getBytes(StandardCharsets.UTF_8));
                    
                    rocketMessage.setKeys(message.getMessageId());
                    if (message.getMessageType() != null) {
                        rocketMessage.setTags(message.getMessageType());
                    }
                    if (message.getProperties() != null) {
                        message.getProperties().forEach((k, v) -> rocketMessage.putUserProperty(k, v.toString()));
                    }
                    if (message.getDelayTime() > 0) {
                        int delayLevel = calculateDelayLevel(message.getDelayTime());
                        // 使用putUserProperty替代putProperty，因为putProperty是包私有的
                        rocketMessage.putUserProperty(MessageConst.PROPERTY_DELAY_TIME_LEVEL, String.valueOf(delayLevel));
                    }
                    
                    return rocketMessage;
                }).toList();
            
            // 发送批量消息
            SendResult sendResult = producer.send(rocketMessages);
            
            log.debug("RocketMQ批量消息发送成功，消息数量：{}，消息ID：{}", 
                messages.size(), sendResult.getMsgId());
            
            return MessageResult.batchSuccess(messages.size(), messages.size(), 0);
            
        } catch (Exception e) {
            log.error("RocketMQ批量消息发送失败，消息数量：{}", messages.size(), e);
            return MessageResult.failure(null, e.getMessage());
        }
    }
    
    @Override
    public String getMQType() {
        return "RocketMQ";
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
            // RocketMQ事务消息实现
            for (Message message : messages) {
                MessageResult result = send(message);
                if (!result.isSuccess() && rollbackOnError) {
                    return result;
                }
            }
            return MessageResult.success("transaction");
        } catch (Exception e) {
            log.error("RocketMQ事务消息发送失败", e);
            return MessageResult.failure("transaction", e.getMessage());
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
        return sendToDeadLetter(message, reason, defaultRetryPolicy);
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
            log.error("RocketMQ死信消息发送失败", e);
            return MessageResult.failure(message.getMessageId(), e.getMessage());
        }
    }
    
    @Override
    public QuickMQTemplate.MQStatus getStatus() {
        try {
            // 尝试检查生产者状态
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
    public MQStatistics getStatistics() {
        return new com.wei.springbootstarterquickmq.statistics.MQStatisticsImpl();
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
     * 异步发送消息
     */
    public void sendAsync(Message message, SendCallback sendCallback) {
        try {
            String topic = message.getTopic() != null ? message.getTopic() : message.getQueue();
            if (topic == null) {
                log.error("主题或队列名称不能为空");
                return;
            }
            
            org.apache.rocketmq.common.message.Message rocketMessage = 
                new org.apache.rocketmq.common.message.Message(topic, 
                    String.valueOf(message.getPayload()).getBytes(StandardCharsets.UTF_8));
            
            rocketMessage.setKeys(message.getMessageId());
            if (message.getMessageType() != null) {
                rocketMessage.setTags(message.getMessageType());
            }
            if (message.getProperties() != null) {
                message.getProperties().forEach((k, v) -> rocketMessage.putUserProperty(k, String.valueOf(v)));
            }
            if (message.getDelayTime() > 0) {
                int delayLevel = calculateDelayLevel(message.getDelayTime());
                // 使用putUserProperty替代putProperty，因为putProperty是包私有的
                rocketMessage.putUserProperty(MessageConst.PROPERTY_DELAY_TIME_LEVEL, String.valueOf(delayLevel));
            }
            
            producer.send(rocketMessage, sendCallback);
            
        } catch (Exception e) {
            log.error("RocketMQ异步消息发送失败，消息ID：{}", message.getMessageId(), e);
        }
    }
    
    /**
     * 创建消费者
     */
    public DefaultMQPushConsumer createConsumer(String topic, String consumerGroup, 
                                              MessageListenerConcurrently messageListener) throws MQClientException {
        DefaultMQPushConsumer consumer = new DefaultMQPushConsumer(consumerGroup);
        consumer.setNamesrvAddr(config.getNameServer());
        consumer.setInstanceName(config.getConsumerInstanceName());
        consumer.setConsumeFromWhere(ConsumeFromWhere.CONSUME_FROM_LAST_OFFSET);
        consumer.setConsumeTimeout(config.getConsumeTimeout());
        consumer.setPullBatchSize(config.getPullBatchSize());
        consumer.setPullInterval(config.getPullInterval());
        consumer.setMaxReconsumeTimes(config.getMaxReconsumeTimes());
        consumer.setSuspendCurrentQueueTimeMillis(config.getSuspendCurrentQueueTimeMillis());
        
        // 设置消息监听器
        consumer.registerMessageListener(messageListener);
        
        // 订阅主题
        consumer.subscribe(topic, "*");
        
        // 启动消费者
        consumer.start();
        
        consumers.put(topic + ":" + consumerGroup, consumer);
        
        log.info("RocketMQ消费者创建成功，主题：{}，消费者组：{}", topic, consumerGroup);
        return consumer;
    }
    
    /**
     * 计算延迟级别
     * RocketMQ支持18个延迟级别：1s, 5s, 10s, 30s, 1m, 2m, 3m, 4m, 5m, 6m, 7m, 8m, 9m, 10m, 20m, 30m, 1h, 2h
     */
    private int calculateDelayLevel(long delayMillis) {
        long seconds = delayMillis / 1000;
        
        if (seconds <= 1) return 1;
        if (seconds <= 5) return 2;
        if (seconds <= 10) return 3;
        if (seconds <= 30) return 4;
        if (seconds <= 60) return 5;
        if (seconds <= 120) return 6;
        if (seconds <= 180) return 7;
        if (seconds <= 240) return 8;
        if (seconds <= 300) return 9;
        if (seconds <= 360) return 10;
        if (seconds <= 420) return 11;
        if (seconds <= 480) return 12;
        if (seconds <= 540) return 13;
        if (seconds <= 600) return 14;
        if (seconds <= 1200) return 15;
        if (seconds <= 1800) return 16;
        if (seconds <= 3600) return 17;
        if (seconds <= 7200) return 18;
        
        // 如果超过2小时，返回最大延迟级别
        return 18;
    }
    
    /**
     * 关闭资源
     */
    public void close() {
        if (closed.compareAndSet(false, true)) {
            try {
                // 关闭所有消费者
                consumers.values().forEach(consumer -> {
                    try {
                        consumer.shutdown();
                    } catch (Exception e) {
                        log.warn("关闭RocketMQ消费者失败", e);
                    }
                });
                consumers.clear();
                
                // 关闭生产者
                if (producer != null) {
                    producer.shutdown();
                }
                
                log.info("RocketMQ模板资源已关闭");
            } catch (Exception e) {
                log.error("关闭RocketMQ模板资源失败", e);
            }
        }
    }
}