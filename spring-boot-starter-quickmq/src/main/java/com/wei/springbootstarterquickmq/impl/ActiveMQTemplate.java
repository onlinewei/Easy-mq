package com.wei.springbootstarterquickmq.impl;

import com.wei.springbootstarterquickmq.config.QuickMQProperties.ActiveMQ;
import com.wei.springbootstarterquickmq.core.QuickMQTemplate;
import com.wei.springbootstarterquickmq.model.Message;
import com.wei.springbootstarterquickmq.model.MessageResult;
import lombok.extern.slf4j.Slf4j;
import org.apache.activemq.ActiveMQConnectionFactory;
import org.apache.activemq.ScheduledMessage;
import org.apache.activemq.command.ActiveMQTextMessage;

import jakarta.jms.*;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * ActiveMQ模板实现
 * 
 * @author QuickMQ Team
 * @since 1.0.0
 */
@Slf4j
public class ActiveMQTemplate implements QuickMQTemplate {
    
    private final ActiveMQ config;
    private final ActiveMQConnectionFactory connectionFactory;
    private final ConcurrentHashMap<String, Session> sessions;
    private final ConcurrentHashMap<String, MessageProducer> producers;
    private final ConcurrentHashMap<String, MessageConsumer> consumers;
    private final AtomicBoolean closed = new AtomicBoolean(false);
    
    public ActiveMQTemplate(ActiveMQ config) throws JMSException {
        this.config = config;
        this.sessions = new ConcurrentHashMap<>();
        this.producers = new ConcurrentHashMap<>();
        this.consumers = new ConcurrentHashMap<>();
        
        // 创建连接工厂
        this.connectionFactory = new ActiveMQConnectionFactory(config.getBrokerUrl());
        connectionFactory.setUserName(config.getUsername());
        connectionFactory.setPassword(config.getPassword());
        connectionFactory.setClientID(config.getClientId());
        connectionFactory.setUseAsyncSend(config.isUseAsyncSend());
        connectionFactory.setAlwaysSessionAsync(config.isAlwaysSessionAsync());
        connectionFactory.setUseCompression(config.isUseCompression());
        connectionFactory.setDispatchAsync(config.isDispatchAsync());
        connectionFactory.setOptimizeAcknowledge(config.isOptimizeAcknowledge());
        connectionFactory.setOptimizedMessageDispatch(config.isOptimizedMessageDispatch());
        
        // 设置连接池配置
        // ActiveMQ连接工厂不支持这些方法，使用默认配置
        
        // 设置重连配置
        connectionFactory.setRedeliveryPolicy(createRedeliveryPolicy());
        
        log.info("ActiveMQ模板初始化成功，代理URL：{}", config.getBrokerUrl());
    }
    
    @Override
    public MessageResult send(Message message) {
        try {
            String destination = message.getTopic() != null ? message.getTopic() : message.getQueue();
            if (destination == null) {
                return MessageResult.failure(message.getMessageId(), "主题或队列名称不能为空");
            }
            
            Session session = getOrCreateSession(destination);
            MessageProducer producer = getOrCreateProducer(destination, session);
            
            // 创建JMS消息
            TextMessage jmsMessage = session.createTextMessage(String.valueOf(message.getPayload()));
            jmsMessage.setJMSCorrelationID(message.getMessageId());
            jmsMessage.setJMSType(message.getMessageType());
            
            // 设置消息属性
            if (message.getProperties() != null) {
                message.getProperties().forEach((key, value) -> {
                    try {
                        jmsMessage.setObjectProperty(key, value);
                    } catch (JMSException e) {
                        log.warn("设置消息属性失败：{} = {}", key, value);
                    }
                });
            }
            
            // 设置延迟时间
            if (message.getDelayTime() > 0) {
                jmsMessage.setLongProperty(ScheduledMessage.AMQ_SCHEDULED_DELAY, message.getDelayTime());
            }
            
            // 发送消息
            if (message.getTopic() != null) {
                producer.send(session.createTopic(destination), jmsMessage);
            } else {
                producer.send(session.createQueue(destination), jmsMessage);
            }
            
            log.debug("ActiveMQ消息发送成功，消息ID：{}，目标：{}", message.getMessageId(), destination);
            return MessageResult.success(message.getMessageId());
            
        } catch (Exception e) {
            log.error("ActiveMQ消息发送失败，消息ID：{}", message.getMessageId(), e);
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
            
            String destination = messages.get(0).getTopic() != null ? 
                messages.get(0).getTopic() : messages.get(0).getQueue();
            if (destination == null) {
                return MessageResult.failure(null, "主题或队列名称不能为空");
            }
            
            Session session = getOrCreateSession(destination);
            MessageProducer producer = getOrCreateProducer(destination, session);
            
            // 批量发送消息
            for (Message message : messages) {
                TextMessage jmsMessage = session.createTextMessage(String.valueOf(message.getPayload()));
                jmsMessage.setJMSCorrelationID(message.getMessageId());
                jmsMessage.setJMSType(message.getMessageType());
                
                if (message.getProperties() != null) {
                    message.getProperties().forEach((key, value) -> {
                        try {
                            jmsMessage.setObjectProperty(key, value);
                        } catch (JMSException e) {
                            log.warn("设置消息属性失败：{} = {}", key, value);
                        }
                    });
                }
                
                if (message.getDelayTime() > 0) {
                    jmsMessage.setLongProperty(ScheduledMessage.AMQ_SCHEDULED_DELAY, message.getDelayTime());
                }
                
                if (message.getTopic() != null) {
                    producer.send(session.createTopic(destination), jmsMessage);
                } else {
                    producer.send(session.createQueue(destination), jmsMessage);
                }
            }
            
            log.debug("ActiveMQ批量消息发送成功，消息数量：{}", messages.size());
            return MessageResult.batchSuccess(messages.size(), messages.size(), 0);
            
        } catch (Exception e) {
            log.error("ActiveMQ批量消息发送失败，消息数量：{}", messages.size(), e);
            return MessageResult.failure(null, e.getMessage());
        }
    }
    
    @Override
    public String getMQType() {
        return "ActiveMQ";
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
            String destination = messages.get(0).getTopic() != null ? 
                messages.get(0).getTopic() : messages.get(0).getQueue();
            if (destination == null) {
                return MessageResult.failure(null, "主题或队列名称不能为空");
            }
            
            Session session = getOrCreateSession(destination);
            MessageProducer producer = getOrCreateProducer(destination, session);
            
            if (config.isTransacted()) {
                try {
                    for (Message message : messages) {
                        MessageResult result = send(message);
                        if (!result.isSuccess() && rollbackOnError) {
                            return result;
                        }
                    }
                    return MessageResult.success(null);
                } catch (Exception e) {
                    throw e;
                }
            } else {
                return sendBatch(messages);
            }
        } catch (Exception e) {
            log.error("ActiveMQ事务消息发送失败", e);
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
            // 创建死信队列
            String deadLetterQueue = "DLQ." + (message.getTopic() != null ? message.getTopic() : message.getQueue());
            message.setQueue(deadLetterQueue);
            message.setProperties(new java.util.HashMap<>());
            message.getProperties().put("dead_letter_reason", reason);
            message.getProperties().put("original_destination", message.getTopic() != null ? message.getTopic() : message.getQueue());
            
            return send(message);
        } catch (Exception e) {
            log.error("ActiveMQ死信消息发送失败", e);
            return MessageResult.failure(message.getMessageId(), e.getMessage());
        }
    }
    
    @Override
    public QuickMQTemplate.MQStatus getStatus() {
        try {
            // 尝试创建连接来检查状态
            Connection connection = connectionFactory.createConnection();
            connection.close();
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
            public int getCurrentConnections() { return sessions.size(); }
            @Override
            public int getMaxConnections() { return config.getMaxConnections(); }
            @Override
            public double getAverageResponseTime() { return 0.0; }
            @Override
            public double getThroughput() { return 0.0; }
        };
    }
    
    @Override
    public void close() {
        if (closed.compareAndSet(false, true)) {
            try {
                // 关闭所有消费者
                consumers.values().forEach(consumer -> {
                    try {
                        consumer.close();
                    } catch (Exception e) {
                        log.warn("关闭ActiveMQ消费者失败", e);
                    }
                });
                consumers.clear();
                
                // 关闭所有生产者
                producers.values().forEach(producer -> {
                    try {
                        producer.close();
                    } catch (Exception e) {
                        log.warn("关闭ActiveMQ生产者失败", e);
                    }
                });
                producers.clear();
                
                // 关闭所有会话
                sessions.values().forEach(session -> {
                    try {
                        session.close();
                    } catch (Exception e) {
                        log.warn("关闭ActiveMQ会话失败", e);
                    }
                });
                sessions.clear();
                
                log.info("ActiveMQ模板资源已关闭");
            } catch (Exception e) {
                log.error("关闭ActiveMQ模板资源失败", e);
            }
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
     * 获取或创建会话
     */
    private Session getOrCreateSession(String destination) throws JMSException {
        return sessions.computeIfAbsent(destination, k -> {
            try {
                Connection connection = connectionFactory.createConnection();
                connection.start();
                
                Session session = connection.createSession(
                    config.isTransacted(), 
                    config.isTransacted() ? Session.SESSION_TRANSACTED : Session.AUTO_ACKNOWLEDGE
                );
                
                log.debug("创建ActiveMQ会话成功，目标：{}", destination);
                return session;
            } catch (JMSException e) {
                log.error("创建ActiveMQ会话失败，目标：{}", destination, e);
                throw new RuntimeException("创建ActiveMQ会话失败", e);
            }
        });
    }
    
    /**
     * 获取或创建生产者
     */
    private MessageProducer getOrCreateProducer(String destination, Session session) throws JMSException {
        return producers.computeIfAbsent(destination, k -> {
            try {
                MessageProducer producer = session.createProducer(null);
                
                // 设置生产者属性
                producer.setDeliveryMode(config.getDeliveryMode());
                producer.setPriority(config.getPriority());
                producer.setTimeToLive(config.getTimeToLive());
                
                log.debug("创建ActiveMQ生产者成功，目标：{}", destination);
                return producer;
            } catch (JMSException e) {
                log.error("创建ActiveMQ生产者失败，目标：{}", destination, e);
                throw new RuntimeException("创建ActiveMQ生产者失败", e);
            }
        });
    }
    
    /**
     * 创建消费者
     */
    public MessageConsumer createConsumer(String destination, String selector, 
                                        MessageListener messageListener) throws JMSException {
        Session session = getOrCreateSession(destination);
        Destination jmsDestination;
        
        if (destination.startsWith("topic:")) {
            jmsDestination = session.createTopic(destination.substring(6));
        } else if (destination.startsWith("queue:")) {
            jmsDestination = session.createQueue(destination.substring(6));
        } else {
            // 默认作为队列处理
            jmsDestination = session.createQueue(destination);
        }
        
        MessageConsumer consumer = session.createConsumer(jmsDestination, selector);
        consumer.setMessageListener(messageListener);
        
        consumers.put(destination, consumer);
        
        log.info("ActiveMQ消费者创建成功，目标：{}，选择器：{}", destination, selector);
        return consumer;
    }
    
    /**
     * 创建重连策略
     */
    private org.apache.activemq.RedeliveryPolicy createRedeliveryPolicy() {
        org.apache.activemq.RedeliveryPolicy policy = new org.apache.activemq.RedeliveryPolicy();
        policy.setInitialRedeliveryDelay(config.getInitialRedeliveryDelay());
        policy.setRedeliveryDelay(config.getRedeliveryDelay());
        policy.setMaximumRedeliveries(config.getMaximumRedeliveries());
        policy.setUseExponentialBackOff(config.isUseExponentialBackOff());
        policy.setBackOffMultiplier(config.getBackOffMultiplier());
        policy.setMaximumRedeliveryDelay(config.getMaximumRedeliveryDelay());
        return policy;
    }
    

} 