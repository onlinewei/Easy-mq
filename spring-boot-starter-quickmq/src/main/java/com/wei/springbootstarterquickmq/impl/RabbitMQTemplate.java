package com.wei.springbootstarterquickmq.impl;

import com.wei.springbootstarterquickmq.config.QuickMQProperties.RabbitMQ;
import com.wei.springbootstarterquickmq.core.QuickMQTemplate;
import com.wei.springbootstarterquickmq.core.MessageValidator;
import com.wei.springbootstarterquickmq.model.Message;
import com.wei.springbootstarterquickmq.model.MessageResult;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.core.*;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.rabbit.listener.SimpleMessageListenerContainer;
import org.springframework.amqp.support.converter.Jackson2JsonMessageConverter;
import org.springframework.amqp.support.converter.MessageConverter;
import org.springframework.util.StringUtils;

import java.time.LocalDateTime;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

/**
 * RabbitMQ模板实现
 * 
 * @author QuickMQ Team
 * @since 1.0.0
 */
@Slf4j
public class RabbitMQTemplate implements QuickMQTemplate {
    
    private final RabbitMQ config;
    private final RabbitTemplate rabbitTemplate;
    private final AmqpAdmin amqpAdmin;
    private final ObjectMapper objectMapper;
    private final MessageValidator validator = new MessageValidator.DefaultMessageValidator();
    
    public RabbitMQTemplate(RabbitMQ config) {
        this.config = config;
        this.objectMapper = new ObjectMapper();
        
        // 这里应该通过Spring容器获取，暂时创建默认实例
        // 在实际使用中，这些bean应该由Spring自动注入
        this.rabbitTemplate = createRabbitTemplate();
        this.amqpAdmin = createAmqpAdmin();
        
        initializeRabbitMQ();
    }
    
    @Override
    public MessageResult send(Message message) {
        var check = validator.validate(message);
        if (!check.isOk()) {
            log.warn("消息校验失败：{} - {}", check.getCode(), check.getMessage());
            return MessageResult.failure(message != null ? message.getMessageId() : null,
                    "VALIDATION_FAILED",
                    "消息校验失败",
                    check.getDetail());
        }
        try {
            if (message.getMessageId() == null) {
                message.setMessageId(UUID.randomUUID().toString());
            }
            
            String queue = message.getQueue();
            if (queue == null) {
                queue = "default.queue";
            }
            
            // 确保队列存在
            ensureQueueExists(queue);
            
            // 发送消息
            rabbitTemplate.convertAndSend(queue, message);
            
            log.info("消息发送成功，队列：{}，消息ID：{}", queue, message.getMessageId());
            return MessageResult.success(message.getMessageId());
            
        } catch (Exception e) {
            log.error("消息发送失败，消息ID：{}", message.getMessageId(), e);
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
        var check = validator.validate(message);
        if (!check.isOk()) {
            log.warn("主题消息校验失败：{} - {}", check.getCode(), check.getMessage());
            return MessageResult.failure(message != null ? message.getMessageId() : null,
                    "VALIDATION_FAILED",
                    "消息校验失败",
                    check.getDetail());
        }
        try {
            if (message.getMessageId() == null) {
                message.setMessageId(UUID.randomUUID().toString());
            }
            
            // 确保交换机存在
            ensureExchangeExists(topic);
            
            // 发送消息到主题
            String routingKey = message.getRoutingKey();
            if (routingKey == null) {
                routingKey = "#"; // 默认路由键
            }
            
            rabbitTemplate.convertAndSend(topic, routingKey, message);
            
            log.info("主题消息发送成功，主题：{}，路由键：{}，消息ID：{}", topic, routingKey, message.getMessageId());
            return MessageResult.success(message.getMessageId());
            
        } catch (Exception e) {
            log.error("主题消息发送失败，主题：{}，消息ID：{}", topic, message.getMessageId(), e);
            return MessageResult.failure(message.getMessageId(), e.getMessage());
        }
    }
    
    @Override
    public MessageResult sendDelay(Message message, long delayMillis) {
        var check = validator.validate(message);
        if (!check.isOk()) {
            log.warn("延迟消息校验失败：{} - {}", check.getCode(), check.getMessage());
            return MessageResult.failure(message != null ? message.getMessageId() : null,
                    "VALIDATION_FAILED",
                    "消息校验失败",
                    check.getDetail());
        }
        try {
            if (message.getMessageId() == null) {
                message.setMessageId(UUID.randomUUID().toString());
            }
            
            String queue = message.getQueue();
            if (queue == null) {
                queue = "delay.queue";
            }
            
            // 确保延迟队列存在
            ensureDelayQueueExists(queue, delayMillis);
            
            // 发送延迟消息
            rabbitTemplate.convertAndSend("delay.exchange", queue, message);
            
            log.info("延迟消息发送成功，队列：{}，延迟：{}ms，消息ID：{}", queue, delayMillis, message.getMessageId());
            return MessageResult.delaySuccess(message.getMessageId(), delayMillis);
            
        } catch (Exception e) {
            log.error("延迟消息发送失败，消息ID：{}", message.getMessageId(), e);
            return MessageResult.failure(message.getMessageId(), e.getMessage());
        }
    }
    
    @Override
    public MessageResult sendDelay(String queue, Message message, long delayMillis) {
        message.setQueue(queue);
        return sendDelay(message, delayMillis);
    }
    
    @Override
    public MessageResult sendBatch(List<Message> messages) {
        try {
            int totalCount = messages.size();
            int successCount = 0;
            int failureCount = 0;
            
            for (Message message : messages) {
                var check = validator.validate(message);
                if (!check.isOk()) {
                    failureCount++;
                    log.warn("批量消息单条校验失败：{} - {}", check.getCode(), check.getMessage());
                    continue;
                }
                MessageResult result = send(message);
                if (Boolean.TRUE.equals(result.getSuccess())) {
                    successCount++;
                } else {
                    failureCount++;
                }
            }
            
            log.info("批量消息发送完成，总数：{}，成功：{}，失败：{}", totalCount, successCount, failureCount);
            return MessageResult.batchSuccess(totalCount, successCount, failureCount);
            
        } catch (Exception e) {
            log.error("批量消息发送失败", e);
            return MessageResult.failure(null, "批量发送失败：" + e.getMessage());
        }
    }
    
    @Override
    public String getMQType() {
        return "RabbitMQ";
    }
    
    /**
     * 确保队列存在
     */
    private void ensureQueueExists(String queueName) {
        try {
            Queue queue = QueueBuilder.durable(queueName)
                    .withArgument("x-message-ttl", config.isDeadLetterEnabled() ? 30000L : -1L)
                    .withArgument("x-dead-letter-exchange", config.isDeadLetterEnabled() ? config.getDeadLetterExchange() : "")
                    .withArgument("x-dead-letter-routing-key", config.isDeadLetterEnabled() ? config.getDeadLetterRoutingKey() : "")
                    .withArgument("x-max-priority", config.isPriorityEnabled() ? config.getMaxPriority() : 0)
                    .build();
            
            amqpAdmin.declareQueue(queue);
            log.debug("队列声明成功：{}", queueName);
            
        } catch (Exception e) {
            log.warn("队列声明失败：{}", queueName, e);
        }
    }
    
    /**
     * 确保交换机存在
     */
    private void ensureExchangeExists(String exchangeName) {
        try {
            TopicExchange exchange = new TopicExchange(exchangeName, true, false);
            amqpAdmin.declareExchange(exchange);
            log.debug("交换机声明成功：{}", exchangeName);
            
        } catch (Exception e) {
            log.warn("交换机声明失败：{}", exchangeName, e);
        }
    }
    
    /**
     * 确保延迟队列存在
     */
    private void ensureDelayQueueExists(String queueName, long delayMillis) {
        try {
            // 创建延迟队列
            Queue delayQueue = QueueBuilder.durable(queueName + ".delay")
                    .withArgument("x-message-ttl", delayMillis)
                    .withArgument("x-dead-letter-exchange", "delay.exchange")
                    .withArgument("x-dead-letter-routing-key", queueName)
                    .build();
            
            amqpAdmin.declareQueue(delayQueue);
            
            // 创建延迟交换机
            DirectExchange delayExchange = new DirectExchange("delay.exchange", true, false);
            amqpAdmin.declareExchange(delayExchange);
            
            // 绑定延迟队列到延迟交换机
            Binding binding = BindingBuilder.bind(delayQueue)
                    .to(delayExchange)
                    .with(queueName);
            amqpAdmin.declareBinding(binding);
            
            log.debug("延迟队列声明成功：{}，延迟：{}ms", queueName, delayMillis);
            
        } catch (Exception e) {
            log.warn("延迟队列声明失败：{}", queueName, e);
        }
    }
    
    /**
     * 创建RabbitTemplate
     */
    private RabbitTemplate createRabbitTemplate() {
        // 这里应该通过Spring容器获取，暂时返回null
        // 在实际使用中，这个bean应该由Spring自动注入
        return null;
    }
    
    /**
     * 创建AmqpAdmin
     */
    private AmqpAdmin createAmqpAdmin() {
        // 这里应该通过Spring容器获取，暂时返回null
        // 在实际使用中，这个bean应该由Spring自动注入
        return null;
    }
    
    /**
     * 初始化RabbitMQ
     */
    private void initializeRabbitMQ() {
        try {
            log.info("初始化RabbitMQ，主机：{}，端口：{}", config.getHost(), config.getPort());
            
            // 创建默认队列和交换机
            ensureQueueExists("default.queue");
            ensureExchangeExists("default.topic");
            
            log.info("RabbitMQ初始化完成");
            
        } catch (Exception e) {
            log.error("RabbitMQ初始化失败", e);
        }
    }
} 