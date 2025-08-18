package com.wei.springbootstarterquickmq.autoconfigure;

import com.wei.springbootstarterquickmq.config.QuickMQProperties;
import com.wei.springbootstarterquickmq.core.QuickMQTemplate;
import com.wei.springbootstarterquickmq.factory.QuickMQTemplateFactory;
import com.wei.springbootstarterquickmq.listener.MessageListenerRegistry;
import com.wei.springbootstarterquickmq.listener.QuickMQListenerProcessor;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.ApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;

/**
 * QuickMQ自动配置类
 * 
 * @author QuickMQ Team
 * @since 1.0.0
 */
@Configuration
@ConditionalOnClass(QuickMQTemplate.class)
@ConditionalOnProperty(prefix = "quickmq", name = "enabled", havingValue = "true", matchIfMissing = true)
@EnableConfigurationProperties(QuickMQProperties.class)
@Import({
    MessageListenerRegistry.class,
    QuickMQTemplateFactory.class
})
public class QuickMQAutoConfiguration {
    
    /**
     * 创建QuickMQ模板工厂
     */
    @Bean
    @ConditionalOnMissingBean
    public QuickMQTemplateFactory quickMQTemplateFactory(QuickMQProperties properties, ApplicationContext applicationContext) {
        return new QuickMQTemplateFactory(properties, applicationContext);
    }
    
    /**
     * 创建QuickMQ模板
     */
    @Bean
    @ConditionalOnMissingBean
    public QuickMQTemplate quickMQTemplate(QuickMQTemplateFactory factory) {
        return factory.createTemplate();
    }
    
    /**
     * 创建消息监听器注册表
     */
    @Bean
    @ConditionalOnMissingBean
    public MessageListenerRegistry messageListenerRegistry() {
        return new MessageListenerRegistry();
    }
    
    /**
     * 创建QuickMQ监听器处理器
     */
    @Bean
    @ConditionalOnMissingBean
    public QuickMQListenerProcessor quickMQListenerProcessor(MessageListenerRegistry registry, ApplicationContext applicationContext) {
        return new QuickMQListenerProcessor(registry, applicationContext);
    }
} 