package com.wei.springbootstarterquickmq.example;

import com.wei.springbootstarterquickmq.annotation.QuickMQListener;
import com.wei.springbootstarterquickmq.core.QuickMQTemplate;
import com.wei.springbootstarterquickmq.model.Message;
import com.wei.springbootstarterquickmq.listener.MessageProcessResult;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.util.Arrays;
import java.util.List;
import java.util.UUID;

/**
 * QuickMQ 使用示例
 * 展示基本用法和最佳实践
 * 
 * @author QuickMQ Team
 * @since 1.0.0
 */
@Slf4j
@Component
public class QuickMQExample {
    
    @Autowired
    private QuickMQTemplate quickMQTemplate;
    
    /**
     * 发送简单消息
     */
    public void sendSimpleMessage() {
        Message message = Message.builder()
            .payload("Hello QuickMQ!")
            .queue("demo.queue")
            .messageType("DEMO_MESSAGE")
            .build();
            
        var result = quickMQTemplate.send(message);
        log.info("简单消息发送结果：{}", Boolean.TRUE.equals(result.getSuccess()));
    }
    
    /**
     * 发送延迟消息
     */
    public void sendDelayMessage() {
        Message message = Message.builder()
            .payload("这是一条延迟消息")
            .queue("delay.demo")
            .businessKey("DELAY_" + UUID.randomUUID().toString().substring(0, 8))
            .build();
            
        // 延迟10秒发送
        var result = quickMQTemplate.sendDelay(message, 10000);
        log.info("延迟消息发送结果：{}", Boolean.TRUE.equals(result.getSuccess()));
    }
    
    /**
     * 发送主题消息
     */
    public void sendTopicMessage() {
        Message message = Message.builder()
            .payload("用户登录事件")
            .topic("user.events")
            .routingKey("user.login")
            .messageType("USER_LOGIN")
            .build();
            
        var result = quickMQTemplate.sendToTopic("user.events", message);
        log.info("主题消息发送结果：{}", Boolean.TRUE.equals(result.getSuccess()));
    }
    
    /**
     * 批量发送消息
     */
    public void sendBatchMessages() {
        List<Message> messages = Arrays.asList(
            Message.builder()
                .payload("批量消息1")
                .queue("batch.demo")
                .messageType("BATCH_MESSAGE")
                .build(),
            Message.builder()
                .payload("批量消息2")
                .queue("batch.demo")
                .messageType("BATCH_MESSAGE")
                .build(),
            Message.builder()
                .payload("批量消息3")
                .queue("batch.demo")
                .messageType("BATCH_MESSAGE")
                .build()
        );
        
        var result = quickMQTemplate.sendBatch(messages);
        log.info("批量消息发送结果：{}", Boolean.TRUE.equals(result.getSuccess()));
    }
    
    /**
     * 发送带业务键的消息
     */
    public void sendBusinessMessage() {
        String orderId = "ORDER_" + System.currentTimeMillis();
        
        Message message = Message.builder()
            .payload("订单创建成功")
            .queue("order.processing")
            .messageType("ORDER_CREATED")
            .businessKey(orderId)
            .source("order-service")
            .target("notification-service")
            .priority(5)
            .persistent(true)
            .build();
            
        var result = quickMQTemplate.send(message);
        log.info("业务消息发送结果：{}，订单ID：{}", Boolean.TRUE.equals(result.getSuccess()), orderId);
    }
    
    /**
     * 方法级别的消息监听器示例
     */
    @QuickMQListener(
        queues = "demo.queue",
        messageTypes = "DEMO_MESSAGE",
        concurrency = 2,
        maxRetries = 3
    )
    public MessageProcessResult handleDemoMessage(Message message) {
        log.info("收到演示消息：{}", message.getPayload());
        
        try {
            // 模拟业务处理
            Thread.sleep(100);
            
            log.info("演示消息处理完成，消息ID：{}", message.getMessageId());
            return MessageProcessResult.success(message.getMessageId(), "处理成功");
            
        } catch (Exception e) {
            log.error("演示消息处理失败，消息ID：{}", message.getMessageId(), e);
            return MessageProcessResult.failure(message.getMessageId(), e.getMessage());
        }
    }
    
    /**
     * 处理延迟消息的监听器
     */
    @QuickMQListener(
        queues = "delay.demo",
        messageTypes = "DELAY_MESSAGE",
        concurrency = 1
    )
    public MessageProcessResult handleDelayMessage(Message message) {
        log.info("收到延迟消息：{}，业务键：{}", message.getPayload(), message.getBusinessKey());
        
        // 处理延迟消息逻辑
        return MessageProcessResult.success(message.getMessageId());
    }
    
    /**
     * 处理主题消息的监听器
     */
    @QuickMQListener(
        topics = "user.events",
        routingKeys = "user.login",
        group = "user-event-group",
        concurrency = 3
    )
    public void handleUserLoginEvent(Message message) {
        log.info("收到用户登录事件：{}", message.getPayload());
        
        // 处理用户登录事件
        // 例如：发送欢迎邮件、记录登录日志等
    }
    
    /**
     * 处理批量消息的监听器
     */
    @QuickMQListener(
        queues = "batch.demo",
        messageTypes = "BATCH_MESSAGE",
        concurrency = 5,
        batchSize = 10,
        batchTimeout = 2000
    )
    public MessageProcessResult handleBatchMessage(Message message) {
        log.info("收到批量消息：{}", message.getPayload());
        
        // 处理批量消息逻辑
        return MessageProcessResult.success(message.getMessageId());
    }
    
    /**
     * 处理订单消息的监听器
     */
    @QuickMQListener(
        queues = "order.processing",
        messageTypes = "ORDER_CREATED",
        concurrency = 3,
        maxRetries = 5,
        retryDelay = 2000,
        enableDeadLetter = true,
        deadLetterQueue = "order.dlq"
    )
    public MessageProcessResult handleOrderMessage(Message message) {
        log.info("收到订单消息：{}，业务键：{}", message.getPayload(), message.getBusinessKey());
        
        try {
            // 模拟订单处理逻辑
            processOrder(message);
            
            log.info("订单处理完成，消息ID：{}", message.getMessageId());
            return MessageProcessResult.success(message.getMessageId(), "订单处理成功");
            
        } catch (Exception e) {
            log.error("订单处理失败，消息ID：{}", message.getMessageId(), e);
            
            // 根据异常类型决定是否重试
            if (isRetryableException(e)) {
                return MessageProcessResult.retry(
                    message.getMessageId(), 
                    e.getMessage(), 
                    message.getRetryCount(), 
                    5
                );
            } else {
                return MessageProcessResult.failure(message.getMessageId(), e.getMessage());
            }
        }
    }
    
    /**
     * 模拟订单处理逻辑
     */
    private void processOrder(Message message) throws Exception {
        // 这里应该是实际的订单处理逻辑
        // 例如：验证订单、更新库存、发送通知等
        
        // 模拟处理时间
        Thread.sleep(200);
        
        // 模拟可能的异常
        if (Math.random() < 0.1) {
            throw new RuntimeException("订单处理失败，模拟异常");
        }
    }
    
    /**
     * 判断异常是否可重试
     */
    private boolean isRetryableException(Exception e) {
        // 这里应该根据实际的异常类型来判断
        // 例如：网络异常、数据库连接异常等可以重试
        // 业务逻辑异常等不应该重试
        
        String message = e.getMessage();
        return message != null && (
            message.contains("网络") || 
            message.contains("连接") || 
            message.contains("超时")
        );
    }
    
    /**
     * 获取MQ类型信息
     */
    public void showMQInfo() {
        String mqType = quickMQTemplate.getMQType();
        log.info("当前使用的MQ类型：{}", mqType);
    }
} 