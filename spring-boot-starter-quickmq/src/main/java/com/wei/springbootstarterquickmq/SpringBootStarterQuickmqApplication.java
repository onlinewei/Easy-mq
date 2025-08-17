package com.wei.springbootstarterquickmq;

import com.wei.springbootstarterquickmq.example.QuickMQExample;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.ConfigurableApplicationContext;

/**
 * QuickMQ Spring Boot Starter 示例应用
 * 
 * @author QuickMQ Team
 * @since 1.0.0
 */
@SpringBootApplication
public class SpringBootStarterQuickmqApplication {

    public static void main(String[] args) {
        ConfigurableApplicationContext context = SpringApplication.run(SpringBootStarterQuickmqApplication.class, args);
        
        // 获取QuickMQ示例并演示基本功能
        QuickMQExample example = context.getBean(QuickMQExample.class);
        
        System.out.println("=== QuickMQ 示例演示 ===");
        
        // 显示MQ类型信息
        example.showMQInfo();
        
        // 发送各种类型的消息
        example.sendSimpleMessage();
        example.sendDelayMessage();
        example.sendTopicMessage();
        example.sendBatchMessages();
        example.sendBusinessMessage();
        
        System.out.println("=== 消息发送完成，请查看日志了解详情 ===");
        System.out.println("=== 应用将在30秒后自动关闭 ===");
        
        // 等待一段时间让消息处理完成
        try {
            Thread.sleep(30000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        
        // 关闭应用
        context.close();
    }
}
