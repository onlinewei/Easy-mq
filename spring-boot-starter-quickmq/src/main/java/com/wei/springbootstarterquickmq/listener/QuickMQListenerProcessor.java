package com.wei.springbootstarterquickmq.listener;

import com.wei.springbootstarterquickmq.annotation.QuickMQListener;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.BeansException;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.core.annotation.AnnotationUtils;
import org.springframework.stereotype.Component;
import org.springframework.util.ReflectionUtils;

import java.lang.reflect.Method;
import java.util.Arrays;

/**
 * QuickMQ监听器处理器
 * 处理@QuickMQListener注解
 * 
 * @author QuickMQ Team
 * @since 1.0.0
 */
@Slf4j
@Component
public class QuickMQListenerProcessor implements BeanPostProcessor {
    
    private final MessageListenerRegistry registry;
    
    public QuickMQListenerProcessor(MessageListenerRegistry registry) {
        this.registry = registry;
    }
    
    @Override
    public Object postProcessAfterInitialization(Object bean, String beanName) throws BeansException {
        Class<?> beanClass = bean.getClass();
        
        // 处理类级别的注解
        QuickMQListener classAnnotation = AnnotationUtils.findAnnotation(beanClass, QuickMQListener.class);
        if (classAnnotation != null) {
            processClassAnnotation(bean, beanName, classAnnotation);
        }
        
        // 处理方法级别的注解
        Method[] methods = ReflectionUtils.getAllDeclaredMethods(beanClass);
        for (Method method : methods) {
            QuickMQListener methodAnnotation = AnnotationUtils.findAnnotation(method, QuickMQListener.class);
            if (methodAnnotation != null) {
                processMethodAnnotation(bean, beanName, method, methodAnnotation);
            }
        }
        
        return bean;
    }
    
    /**
     * 处理类级别的注解
     */
    private void processClassAnnotation(Object bean, String beanName, QuickMQListener annotation) {
        log.info("处理类级别的@QuickMQListener注解，Bean：{}", beanName);
        
        // 检查Bean是否实现了MessageListener接口
        if (bean instanceof com.wei.springbootstarterquickmq.listener.MessageListener) {
            com.wei.springbootstarterquickmq.listener.MessageListener listener = 
                (com.wei.springbootstarterquickmq.listener.MessageListener) bean;
            
            // 注册监听器
            registry.registerListener(listener, annotation);
            
        } else {
            log.warn("Bean {} 没有实现MessageListener接口，无法注册为消息监听器", beanName);
        }
    }
    
    /**
     * 处理方法级别的注解
     */
    private void processMethodAnnotation(Object bean, String beanName, Method method, QuickMQListener annotation) {
        log.info("处理方法级别的@QuickMQListener注解，Bean：{}，方法：{}", beanName, method.getName());
        
        // 创建方法监听器包装器
        MethodMessageListener methodListener = new MethodMessageListener(bean, method, annotation);
        
        // 注册监听器
        registry.registerListener(methodListener, annotation);
    }
    
    /**
     * 方法消息监听器包装器
     */
    private static class MethodMessageListener implements com.wei.springbootstarterquickmq.listener.MessageListener {
        
        private final Object bean;
        private final Method method;
        private final QuickMQListener annotation;
        
        public MethodMessageListener(Object bean, Method method, QuickMQListener annotation) {
            this.bean = bean;
            this.method = method;
            this.annotation = annotation;
            
            // 设置方法可访问
            ReflectionUtils.makeAccessible(method);
        }
        
        @Override
        public MessageProcessResult onMessage(com.wei.springbootstarterquickmq.model.Message message) {
            try {
                // 调用方法
                Object result = method.invoke(bean, message);
                
                if (result instanceof MessageProcessResult) {
                    return (MessageProcessResult) result;
                } else {
                    // 如果方法返回的不是MessageProcessResult，创建一个成功的结果
                    return MessageProcessResult.success(message.getMessageId(), result);
                }
                
            } catch (Exception e) {
                log.error("方法消息处理失败，Bean：{}，方法：{}，消息ID：{}", 
                    bean.getClass().getSimpleName(), method.getName(), message.getMessageId(), e);
                
                return MessageProcessResult.failure(message.getMessageId(), e.getMessage());
            }
        }
        
        @Override
        public String getListenerName() {
            return bean.getClass().getSimpleName() + "." + method.getName();
        }
        
        @Override
        public int getPriority() {
            return annotation.priority();
        }
        
        @Override
        public boolean supportsMessageType(String messageType) {
            String[] messageTypes = annotation.messageTypes();
            return messageTypes.length == 0 || Arrays.asList(messageTypes).contains(messageType);
        }
        
        @Override
        public boolean supportsQueue(String queue) {
            String[] queues = annotation.queues();
            return queues.length == 0 || Arrays.asList(queues).contains(queue);
        }
        
        @Override
        public boolean supportsTopic(String topic) {
            String[] topics = annotation.topics();
            return topics.length == 0 || Arrays.asList(topics).contains(topic);
        }
    }
} 