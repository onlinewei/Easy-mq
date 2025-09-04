package com.wei.springbootstarterquickmq.core;

import com.wei.springbootstarterquickmq.model.Message;
import com.wei.springbootstarterquickmq.model.MessageValidationResult;

/**
 * 消息校验器
 */
public interface MessageValidator {

    MessageValidationResult validate(Message message);

    /**
     * 默认校验器：校验最基本的字段
     */
    class DefaultMessageValidator implements MessageValidator {
        @Override
        public MessageValidationResult validate(Message message) {
            if (message == null) {
                return MessageValidationResult.error("NULL", "消息为空", "Message is null");
            }
            if (message.getPayload() == null) {
                return MessageValidationResult.error("NO_PAYLOAD", "消息载荷为空", "Payload cannot be null");
            }
            if (message.getQueue() == null && message.getTopic() == null) {
                return MessageValidationResult.error("NO_DESTINATION", "未指定队列或主题", "queue/topic must be set at least one");
            }
            return MessageValidationResult.ok();
        }
    }
} 