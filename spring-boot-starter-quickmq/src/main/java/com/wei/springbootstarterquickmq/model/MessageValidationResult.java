package com.wei.springbootstarterquickmq.model;

import lombok.Data;
import lombok.Builder;
import lombok.NoArgsConstructor;
import lombok.AllArgsConstructor;

import java.io.Serializable;

/**
 * 消息校验结果
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class MessageValidationResult implements Serializable {
    private static final long serialVersionUID = 1L;

    private Boolean valid;
    private String code;
    private String message;
    private String detail;

    public static MessageValidationResult ok() {
        return MessageValidationResult.builder()
                .valid(true)
                .code("VALID")
                .message("消息有效")
                .build();
    }

    public static MessageValidationResult error(String code, String message, String detail) {
        return MessageValidationResult.builder()
                .valid(false)
                .code(code)
                .message(message)
                .detail(detail)
                .build();
    }

    public boolean isOk() {
        return Boolean.TRUE.equals(valid);
    }
} 