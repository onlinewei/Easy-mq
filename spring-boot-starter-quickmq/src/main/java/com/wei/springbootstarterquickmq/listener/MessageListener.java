package com.wei.springbootstarterquickmq.listener;

import com.wei.springbootstarterquickmq.model.Message;

/**
 * 消息监听器接口
 * 定义消息处理的标准方法
 * 
 * @author QuickMQ Team
 * @since 1.0.0
 */
public interface MessageListener {
    
    /**
     * 处理消息
     * 
     * @param message 消息对象
     * @return 处理结果
     */
    MessageProcessResult onMessage(Message message);
    
    /**
     * 获取监听器名称
     * 
     * @return 监听器名称
     */
    default String getListenerName() {
        return this.getClass().getSimpleName();
    }
    
    /**
     * 获取监听器优先级
     * 数值越小优先级越高
     * 
     * @return 优先级
     */
    default int getPriority() {
        return 0;
    }
    
    /**
     * 是否支持该消息类型
     * 
     * @param messageType 消息类型
     * @return 是否支持
     */
    default boolean supportsMessageType(String messageType) {
        return true;
    }
    
    /**
     * 是否支持该队列
     * 
     * @param queue 队列名称
     * @return 是否支持
     */
    default boolean supportsQueue(String queue) {
        return true;
    }
    
    /**
     * 是否支持该主题
     * 
     * @param topic 主题名称
     * @return 是否支持
     */
    default boolean supportsTopic(String topic) {
        return true;
    }
    
    /**
     * 消息处理前的回调
     * 
     * @param message 消息对象
     */
    default void beforeProcess(Message message) {
        // 默认空实现
    }
    
    /**
     * 消息处理后的回调
     * 
     * @param message 消息对象
     * @param result 处理结果
     */
    default void afterProcess(Message message, MessageProcessResult result) {
        // 默认空实现
    }
    
    /**
     * 消息处理异常的回调
     * 
     * @param message 消息对象
     * @param exception 异常
     */
    default void onError(Message message, Exception exception) {
        // 默认空实现
    }
} 