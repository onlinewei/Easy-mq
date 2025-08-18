package com.wei.springbootstarterquickmq.factory;

import com.wei.springbootstarterquickmq.config.QuickMQProperties;
import com.wei.springbootstarterquickmq.core.QuickMQTemplate;
import com.wei.springbootstarterquickmq.impl.RabbitMQTemplate;
import com.wei.springbootstarterquickmq.impl.KafkaTemplate;
import com.wei.springbootstarterquickmq.impl.RocketMQTemplate;
import com.wei.springbootstarterquickmq.impl.ActiveMQTemplate;
import com.wei.springbootstarterquickmq.impl.PulsarTemplate;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.ApplicationContext;
import org.springframework.stereotype.Component;

/**
 * QuickMQ模板工厂
 * 根据配置创建对应的MQ实现
 * 
 * @author QuickMQ Team
 * @since 1.0.0
 */
@Slf4j
@Component
public class QuickMQTemplateFactory {
    
    private final QuickMQProperties properties;
    private final ApplicationContext applicationContext;
    
    @Autowired
    public QuickMQTemplateFactory(QuickMQProperties properties, ApplicationContext applicationContext) {
        this.properties = properties;
        this.applicationContext = applicationContext;
    }
    
    /**
     * 创建QuickMQ模板
     * 
     * @return QuickMQ模板实例
     */
    public QuickMQTemplate createTemplate() {
        String mqType = properties.getType().toLowerCase();
        log.info("创建QuickMQ模板，MQ类型：{}", mqType);
        
        switch (mqType) {
            case "rabbitmq":
                return createRabbitMQTemplate();
            case "kafka":
                return createKafkaTemplate();
            case "rocketmq":
                return createRocketMQTemplate();
            case "activemq":
                return createActiveMQTemplate();
            case "pulsar":
                return createPulsarTemplate();
            default:
                log.warn("不支持的MQ类型：{}，使用默认的RabbitMQ", mqType);
                return createRabbitMQTemplate();
        }
    }
    
    /**
     * 创建RabbitMQ模板
     */
    private QuickMQTemplate createRabbitMQTemplate() {
        log.info("创建RabbitMQ模板");
        try {
            return new RabbitMQTemplate(properties.getRabbitmq());
        } catch (Exception e) {
            log.error("创建RabbitMQ模板失败", e);
            throw new RuntimeException("创建RabbitMQ模板失败", e);
        }
    }
    
    /**
     * 创建Kafka模板
     */
    private QuickMQTemplate createKafkaTemplate() {
        log.info("创建Kafka模板");
        try {
            return new KafkaTemplate(properties.getKafka());
        } catch (Exception e) {
            log.error("创建Kafka模板失败", e);
            throw new RuntimeException("创建Kafka模板失败", e);
        }
    }
    
    /**
     * 创建RocketMQ模板
     */
    private QuickMQTemplate createRocketMQTemplate() {
        log.info("创建RocketMQ模板");
        try {
            return new RocketMQTemplate(properties.getRocketmq());
        } catch (Exception e) {
            log.error("创建RocketMQ模板失败", e);
            throw new RuntimeException("创建RocketMQ模板失败", e);
        }
    }
    
    /**
     * 创建ActiveMQ模板
     */
    private QuickMQTemplate createActiveMQTemplate() {
        log.info("创建ActiveMQ模板");
        try {
            return new ActiveMQTemplate(properties.getActivemq());
        } catch (Exception e) {
            log.error("创建ActiveMQ模板失败", e);
            throw new RuntimeException("创建ActiveMQ模板失败", e);
        }
    }
    
    /**
     * 创建Pulsar模板
     */
    private QuickMQTemplate createPulsarTemplate() {
        log.info("创建Pulsar模板");
        try {
            return new PulsarTemplate(properties.getPulsar());
        } catch (Exception e) {
            log.error("创建Pulsar模板失败", e);
            throw new RuntimeException("创建Pulsar模板失败", e);
        }
    }
} 