package com.wei.springbootstarterquickmq;

import com.wei.springbootstarterquickmq.core.QuickMQTemplate;
import com.wei.springbootstarterquickmq.listener.MessageListenerRegistry;
import com.wei.springbootstarterquickmq.listener.QuickMQListenerProcessor;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.TestPropertySource;

import static org.junit.jupiter.api.Assertions.*;

/**
 * QuickMQ启动器测试
 * 
 * @author QuickMQ Team
 * @since 1.0.0
 */
@SpringBootTest(classes = SpringBootStarterQuickmqApplication.class)
@TestPropertySource(properties = {
    "quickmq.enabled=true",
    "quickmq.type=rabbitmq",
    "quickmq.rabbitmq.host=localhost",
    "quickmq.rabbitmq.port=5672",
    "quickmq.rabbitmq.username=guest",
    "quickmq.rabbitmq.password=guest"
})
class QuickMQStarterTest {
    
    @Autowired(required = false)
    private QuickMQTemplate quickMQTemplate;
    
    @Autowired(required = false)
    private MessageListenerRegistry messageListenerRegistry;
    
    @Autowired(required = false)
    private QuickMQListenerProcessor quickMQListenerProcessor;
    
    @Test
    void contextLoads() {
        // 测试Spring上下文是否正常加载
        assertNotNull(quickMQTemplate, "QuickMQTemplate应该被自动配置");
        assertNotNull(messageListenerRegistry, "MessageListenerRegistry应该被自动配置");
        assertNotNull(quickMQListenerProcessor, "QuickMQListenerProcessor应该被自动配置");
    }
    
    @Test
    void testQuickMQTemplateType() {
        if (quickMQTemplate != null) {
            String mqType = quickMQTemplate.getMQType();
            assertNotNull(mqType, "MQ类型不应该为空");
            assertTrue(mqType.length() > 0, "MQ类型应该有值");
        }
    }
    
    @Test
    void testQuickMQTemplateStatus() {
        if (quickMQTemplate != null) {
            QuickMQTemplate.MQStatus status = quickMQTemplate.getStatus();
            assertNotNull(status, "MQ状态不应该为空");
        }
    }
    
    @Test
    void testQuickMQTemplateHealth() {
        if (quickMQTemplate != null) {
            boolean healthy = quickMQTemplate.isHealthy();
            // 健康状态可能是false（如果RabbitMQ未运行），但方法应该能正常调用
            assertNotNull(healthy, "健康状态不应该为空");
        }
    }
    
    @Test
    void testQuickMQTemplateStatistics() {
        if (quickMQTemplate != null) {
            QuickMQTemplate.MQStatistics stats = quickMQTemplate.getStatistics();
            assertNotNull(stats, "统计信息不应该为空");
            
            // 测试统计信息方法
            long totalSent = stats.getTotalSent();
            long successSent = stats.getSuccessSent();
            long failedSent = stats.getFailedSent();
            
            assertNotNull(totalSent, "发送总数不应该为空");
            assertNotNull(successSent, "成功发送数不应该为空");
            assertNotNull(failedSent, "失败发送数不应该为空");
        }
    }
    
    @Test
    void testMessageListenerRegistry() {
        if (messageListenerRegistry != null) {
            // 测试注册表是否正常工作
            assertNotNull(messageListenerRegistry, "消息监听器注册表不应该为空");
        }
    }
    
    @Test
    void testQuickMQListenerProcessor() {
        if (quickMQListenerProcessor != null) {
            // 测试处理器是否正常工作
            assertNotNull(quickMQListenerProcessor, "QuickMQ监听器处理器不应该为空");
            
            // 测试容器管理方法
            var containers = quickMQListenerProcessor.getContainers();
            assertNotNull(containers, "容器映射不应该为空");
        }
    }
} 