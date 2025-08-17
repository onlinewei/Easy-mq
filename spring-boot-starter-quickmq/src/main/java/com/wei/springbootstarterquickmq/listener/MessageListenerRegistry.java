package com.wei.springbootstarterquickmq.listener;

import com.wei.springbootstarterquickmq.annotation.QuickMQListener;
import com.wei.springbootstarterquickmq.model.Message;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * 消息监听器注册表
 * 管理所有注册的消息监听器
 * 
 * @author QuickMQ Team
 * @since 1.0.0
 */
@Slf4j
@Component
public class MessageListenerRegistry {
    
    /**
     * 队列监听器映射
     */
    private final Map<String, List<MessageListener>> queueListeners = new ConcurrentHashMap<>();
    
    /**
     * 主题监听器映射
     */
    private final Map<String, List<MessageListener>> topicListeners = new ConcurrentHashMap<>();
    
    /**
     * 消息类型监听器映射
     */
    private final Map<String, List<MessageListener>> messageTypeListeners = new ConcurrentHashMap<>();
    
    /**
     * 所有监听器列表
     */
    private final List<MessageListener> allListeners = new CopyOnWriteArrayList<>();
    
    /**
     * 注册消息监听器
     * 
     * @param listener 监听器
     * @param annotation 注解
     */
    public void registerListener(MessageListener listener, QuickMQListener annotation) {
        log.info("注册消息监听器：{}", listener.getListenerName());
        
        // 添加到所有监听器列表
        allListeners.add(listener);
        
        // 按优先级排序
        allListeners.sort(Comparator.comparingInt(MessageListener::getPriority));
        
        // 注册队列监听器
        String[] queues = annotation.queues();
        if (queues.length > 0) {
            for (String queue : queues) {
                registerQueueListener(queue, listener);
            }
        } else {
            // 如果没有指定队列，注册到默认队列
            registerQueueListener("default.queue", listener);
        }
        
        // 注册主题监听器
        String[] topics = annotation.topics();
        if (topics.length > 0) {
            for (String topic : topics) {
                registerTopicListener(topic, listener);
            }
        }
        
        // 注册消息类型监听器
        String[] messageTypes = annotation.messageTypes();
        if (messageTypes.length > 0) {
            for (String messageType : messageTypes) {
                registerMessageTypeListener(messageType, listener);
            }
        }
        
        log.info("消息监听器注册完成：{}", listener.getListenerName());
    }
    
    /**
     * 注册队列监听器
     */
    private void registerQueueListener(String queue, MessageListener listener) {
        queueListeners.computeIfAbsent(queue, k -> new CopyOnWriteArrayList<>()).add(listener);
        log.debug("注册队列监听器，队列：{}，监听器：{}", queue, listener.getListenerName());
    }
    
    /**
     * 注册主题监听器
     */
    private void registerTopicListener(String topic, MessageListener listener) {
        topicListeners.computeIfAbsent(topic, k -> new CopyOnWriteArrayList<>()).add(listener);
        log.debug("注册主题监听器，主题：{}，监听器：{}", topic, listener.getListenerName());
    }
    
    /**
     * 注册消息类型监听器
     */
    private void registerMessageTypeListener(String messageType, MessageListener listener) {
        messageTypeListeners.computeIfAbsent(messageType, k -> new CopyOnWriteArrayList<>()).add(listener);
        log.debug("注册消息类型监听器，类型：{}，监听器：{}", messageType, listener.getListenerName());
    }
    
    /**
     * 获取队列监听器
     * 
     * @param queue 队列名称
     * @return 监听器列表
     */
    public List<MessageListener> getQueueListeners(String queue) {
        List<MessageListener> listeners = queueListeners.get(queue);
        if (listeners != null) {
            return new ArrayList<>(listeners);
        }
        return Collections.emptyList();
    }
    
    /**
     * 获取主题监听器
     * 
     * @param topic 主题名称
     * @return 监听器列表
     */
    public List<MessageListener> getTopicListeners(String topic) {
        List<MessageListener> listeners = topicListeners.get(topic);
        if (listeners != null) {
            return new ArrayList<>(listeners);
        }
        return Collections.emptyList();
    }
    
    /**
     * 获取消息类型监听器
     * 
     * @param messageType 消息类型
     * @return 监听器列表
     */
    public List<MessageListener> getMessageTypeListeners(String messageType) {
        List<MessageListener> listeners = messageTypeListeners.get(messageType);
        if (listeners != null) {
            return new ArrayList<>(listeners);
        }
        return Collections.emptyList();
    }
    
    /**
     * 获取所有监听器
     * 
     * @return 监听器列表
     */
    public List<MessageListener> getAllListeners() {
        return new ArrayList<>(allListeners);
    }
    
    /**
     * 获取匹配的监听器
     * 
     * @param message 消息
     * @return 匹配的监听器列表
     */
    public List<MessageListener> getMatchingListeners(Message message) {
        Set<MessageListener> matchingListeners = new LinkedHashSet<>();
        
        // 按优先级排序的监听器
        List<MessageListener> sortedListeners = new ArrayList<>(allListeners);
        sortedListeners.sort(Comparator.comparingInt(MessageListener::getPriority));
        
        for (MessageListener listener : sortedListeners) {
            if (isListenerMatching(listener, message)) {
                matchingListeners.add(listener);
            }
        }
        
        return new ArrayList<>(matchingListeners);
    }
    
    /**
     * 检查监听器是否匹配消息
     * 
     * @param listener 监听器
     * @param message 消息
     * @return 是否匹配
     */
    private boolean isListenerMatching(MessageListener listener, Message message) {
        // 检查队列匹配
        if (message.getQueue() != null && !listener.supportsQueue(message.getQueue())) {
            return false;
        }
        
        // 检查主题匹配
        if (message.getTopic() != null && !listener.supportsTopic(message.getTopic())) {
            return false;
        }
        
        // 检查消息类型匹配
        if (message.getMessageType() != null && !listener.supportsMessageType(message.getMessageType())) {
            return false;
        }
        
        return true;
    }
    
    /**
     * 移除监听器
     * 
     * @param listener 监听器
     */
    public void removeListener(MessageListener listener) {
        log.info("移除消息监听器：{}", listener.getListenerName());
        
        // 从所有监听器列表移除
        allListeners.remove(listener);
        
        // 从各种映射中移除
        queueListeners.values().forEach(listeners -> listeners.remove(listener));
        topicListeners.values().forEach(listeners -> listeners.remove(listener));
        messageTypeListeners.values().forEach(listeners -> listeners.remove(listener));
        
        // 清理空的映射项
        queueListeners.entrySet().removeIf(entry -> entry.getValue().isEmpty());
        topicListeners.entrySet().removeIf(entry -> entry.getValue().isEmpty());
        messageTypeListeners.entrySet().removeIf(entry -> entry.getValue().isEmpty());
        
        log.info("消息监听器移除完成：{}", listener.getListenerName());
    }
    
    /**
     * 清空所有监听器
     */
    public void clearAllListeners() {
        log.info("清空所有消息监听器");
        
        allListeners.clear();
        queueListeners.clear();
        topicListeners.clear();
        messageTypeListeners.clear();
        
        log.info("所有消息监听器已清空");
    }
    
    /**
     * 获取注册统计信息
     * 
     * @return 统计信息
     */
    public Map<String, Object> getStatistics() {
        Map<String, Object> stats = new HashMap<>();
        stats.put("totalListeners", allListeners.size());
        stats.put("queueListeners", queueListeners.size());
        stats.put("topicListeners", topicListeners.size());
        stats.put("messageTypeListeners", messageTypeListeners.size());
        stats.put("registeredQueues", new ArrayList<>(queueListeners.keySet()));
        stats.put("registeredTopics", new ArrayList<>(topicListeners.keySet()));
        stats.put("registeredMessageTypes", new ArrayList<>(messageTypeListeners.keySet()));
        return stats;
    }
} 