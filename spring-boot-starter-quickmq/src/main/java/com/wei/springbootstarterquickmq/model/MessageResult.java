package com.wei.springbootstarterquickmq.model;

import lombok.Data;
import lombok.Builder;
import lombok.NoArgsConstructor;
import lombok.AllArgsConstructor;

import java.io.Serializable;
import java.time.LocalDateTime;

/**
 * 消息发送结果
 * 
 * @author QuickMQ Team
 * @since 1.0.0
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class MessageResult implements Serializable {
    
    private static final long serialVersionUID = 1L;
    
    /**
     * 是否成功
     */
    private Boolean success;
    
    /**
     * 消息ID
     */
    private String messageId;
    
    /**
     * 结果码
     */
    private String code;
    
    /**
     * 结果消息
     */
    private String message;
    
    /**
     * 错误详情
     */
    private String errorDetail;
    
    /**
     * 发送时间
     */
    private LocalDateTime sendTime;
    
    /**
     * 队列名称
     */
    private String queue;
    
    /**
     * 主题名称
     */
    private String topic;
    
    /**
     * 路由键
     */
    private String routingKey;
    
    /**
     * 延迟时间（毫秒）
     */
    private Long delayMillis;
    
    /**
     * 过期时间
     */
    private LocalDateTime expirationTime;
    
    /**
     * 消息大小（字节）
     */
    private Long size;
    
    /**
     * 重试次数
     */
    private Integer retryCount;
    
    /**
     * 是否持久化
     */
    private Boolean persistent;
    
    /**
     * 优先级
     */
    private Integer priority;
    
    /**
     * 业务键
     */
    private String businessKey;
    
    /**
     * 消息来源
     */
    private String source;
    
    /**
     * 消息目标
     */
    private String target;
    
    /**
     * 创建成功结果
     */
    public static MessageResult success(String messageId) {
        return MessageResult.builder()
                .success(true)
                .messageId(messageId)
                .code("SUCCESS")
                .message("消息发送成功")
                .sendTime(LocalDateTime.now())
                .build();
    }
    
    /**
     * 创建失败结果
     */
    public static MessageResult failure(String messageId, String errorDetail) {
        return MessageResult.builder()
                .success(false)
                .messageId(messageId)
                .code("FAILED")
                .message("消息发送失败")
                .errorDetail(errorDetail)
                .sendTime(LocalDateTime.now())
                .build();
    }
    
    /**
     * 创建失败结果（带错误码）
     */
    public static MessageResult failure(String messageId, String code, String message, String errorDetail) {
        return MessageResult.builder()
                .success(false)
                .messageId(messageId)
                .code(code)
                .message(message)
                .errorDetail(errorDetail)
                .sendTime(LocalDateTime.now())
                .build();
    }
    
    /**
     * 创建延迟发送结果
     */
    public static MessageResult delaySuccess(String messageId, Long delayMillis) {
        return MessageResult.builder()
                .success(true)
                .messageId(messageId)
                .code("DELAY_SUCCESS")
                .message("延迟消息发送成功")
                .delayMillis(delayMillis)
                .sendTime(LocalDateTime.now())
                .build();
    }
    
    /**
     * 创建批量发送结果
     */
    public static MessageResult batchSuccess(int totalCount, int successCount, int failureCount) {
        String message = String.format("批量发送完成，总数：%d，成功：%d，失败：%d", totalCount, successCount, failureCount);
        return MessageResult.builder()
                .success(successCount > 0)
                .code("BATCH_SUCCESS")
                .message(message)
                .sendTime(LocalDateTime.now())
                .build();
    }
    
    /**
     * 检查是否成功
     */
    public boolean isSuccess() {
        return success != null && success;
    }
    
    /**
     * 检查是否失败
     */
    public boolean isFailure() {
        return !isSuccess();
    }
    
    /**
     * 获取错误信息
     */
    public String getErrorMessage() {
        return errorDetail != null ? errorDetail : message;
    }
} 