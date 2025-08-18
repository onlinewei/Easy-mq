package com.wei.springbootstarterquickmq.listener;

import lombok.Data;
import lombok.Builder;
import lombok.NoArgsConstructor;
import lombok.AllArgsConstructor;

import java.io.Serializable;
import java.time.LocalDateTime;

/**
 * 消息处理结果
 * 
 * @author QuickMQ Team
 * @since 1.0.0
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class MessageProcessResult implements Serializable {
    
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
     * 处理结果码
     */
    private String code;
    
    /**
     * 处理结果消息
     */
    private String message;
    
    /**
     * 错误详情
     */
    private String errorDetail;
    
    /**
     * 处理开始时间
     */
    private LocalDateTime processStartTime;
    
    /**
     * 处理结束时间
     */
    private LocalDateTime processEndTime;
    
    /**
     * 处理耗时（毫秒）
     */
    private Long processTimeMillis;
    
    /**
     * 是否需要重试
     */
    private Boolean needRetry;
    
    /**
     * 重试次数
     */
    private Integer retryCount;
    
    /**
     * 最大重试次数
     */
    private Integer maxRetryCount;
    
    /**
     * 重试延迟（毫秒）
     */
    private Long retryDelayMillis;
    
    /**
     * 处理数据
     */
    private Object data;
    
    /**
     * 业务键
     */
    private String businessKey;
    
    /**
     * 处理者名称
     */
    private String processorName;
    
    /**
     * 处理者ID
     */
    private String processorId;
    
    /**
     * 处理状态
     */
    private ProcessStatus status;
    
    /**
     * 创建成功结果
     */
    public static MessageProcessResult success(String messageId) {
        LocalDateTime now = LocalDateTime.now();
        return MessageProcessResult.builder()
                .success(true)
                .messageId(messageId)
                .code("PROCESS_SUCCESS")
                .message("消息处理成功")
                .processStartTime(now)
                .processEndTime(now)
                .processTimeMillis(0L)
                .needRetry(false)
                .status(ProcessStatus.COMPLETED)
                .build();
    }
    
    /**
     * 创建成功结果（带数据）
     */
    public static MessageProcessResult success(String messageId, Object data) {
        LocalDateTime now = LocalDateTime.now();
        return MessageProcessResult.builder()
                .success(true)
                .messageId(messageId)
                .code("PROCESS_SUCCESS")
                .message("消息处理成功")
                .processStartTime(now)
                .processEndTime(now)
                .processTimeMillis(0L)
                .needRetry(false)
                .data(data)
                .status(ProcessStatus.COMPLETED)
                .build();
    }
    
    /**
     * 创建失败结果
     */
    public static MessageProcessResult failure(String messageId, String errorDetail) {
        LocalDateTime now = LocalDateTime.now();
        return MessageProcessResult.builder()
                .success(false)
                .messageId(messageId)
                .code("PROCESS_FAILED")
                .message("消息处理失败")
                .errorDetail(errorDetail)
                .processStartTime(now)
                .processEndTime(now)
                .processTimeMillis(0L)
                .needRetry(true)
                .status(ProcessStatus.FAILED)
                .build();
    }
    
    /**
     * 创建失败结果（带错误码）
     */
    public static MessageProcessResult failure(String messageId, String code, String message, String errorDetail) {
        LocalDateTime now = LocalDateTime.now();
        return MessageProcessResult.builder()
                .success(false)
                .messageId(messageId)
                .code(code)
                .message(message)
                .errorDetail(errorDetail)
                .processStartTime(now)
                .processEndTime(now)
                .processTimeMillis(0L)
                .needRetry(true)
                .status(ProcessStatus.FAILED)
                .build();
    }
    
    /**
     * 创建重试结果
     */
    public static MessageProcessResult retry(String messageId, String errorDetail, Integer retryCount, Integer maxRetryCount) {
        LocalDateTime now = LocalDateTime.now();
        return MessageProcessResult.builder()
                .success(false)
                .messageId(messageId)
                .code("PROCESS_RETRY")
                .message("消息处理失败，需要重试")
                .errorDetail(errorDetail)
                .processStartTime(now)
                .processEndTime(now)
                .processTimeMillis(0L)
                .needRetry(retryCount < maxRetryCount)
                .retryCount(retryCount)
                .maxRetryCount(maxRetryCount)
                .status(ProcessStatus.RETRY)
                .build();
    }
    
    /**
     * 创建处理中结果
     */
    public static MessageProcessResult processing(String messageId) {
        LocalDateTime now = LocalDateTime.now();
        return MessageProcessResult.builder()
                .success(null)
                .messageId(messageId)
                .code("PROCESSING")
                .message("消息处理中")
                .processStartTime(now)
                .needRetry(false)
                .status(ProcessStatus.PROCESSING)
                .build();
    }
    
    /**
     * 设置处理结束时间并计算耗时
     */
    public void setProcessEndTime(LocalDateTime processEndTime) {
        this.processEndTime = processEndTime;
        if (this.processStartTime != null && this.processEndTime != null) {
            this.processTimeMillis = java.time.Duration.between(this.processStartTime, this.processEndTime).toMillis();
        }
    }
    
    /**
     * 处理状态枚举
     */
    public enum ProcessStatus {
        PENDING,    // 待处理
        PROCESSING, // 处理中
        COMPLETED,  // 已完成
        FAILED,     // 失败
        RETRY,      // 重试中
        CANCELLED   // 已取消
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
     * 检查是否需要重试
     */
    public boolean needRetry() {
        return needRetry != null && needRetry;
    }
    
    /**
     * 获取错误信息
     */
    public String getErrorMessage() {
        return errorDetail != null ? errorDetail : message;
    }

}