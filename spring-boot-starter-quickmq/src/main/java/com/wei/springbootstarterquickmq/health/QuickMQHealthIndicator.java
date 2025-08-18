package com.wei.springbootstarterquickmq.health;

import com.wei.springbootstarterquickmq.core.QuickMQTemplate;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.stereotype.Component;

import java.util.HashMap;
import java.util.Map;

/**
 * QuickMQ健康检查指示器
 * 集成Spring Boot Actuator的健康检查功能
 * 
 * @author QuickMQ Team
 * @since 1.0.0
 */
@Slf4j
@Component
@ConditionalOnClass(name = "org.springframework.boot.actuator.health.HealthIndicator")
public class QuickMQHealthIndicator {
    
    @Autowired(required = false)
    private QuickMQTemplate quickMQTemplate;
    
    /**
     * 执行健康检查
     * 
     * @return 健康检查结果
     */
    public HealthResult health() {
        try {
            if (quickMQTemplate == null) {
                return new HealthResult(false, "QuickMQTemplate not available", "NOT_AVAILABLE");
            }
            
            // 检查MQ连接状态
            String mqType = quickMQTemplate.getMQType();
            QuickMQTemplate.MQStatus status = quickMQTemplate.getStatus();
            boolean healthy = quickMQTemplate.isHealthy();
            
            // 获取统计信息
            QuickMQTemplate.MQStatistics stats = quickMQTemplate.getStatistics();
            
            Map<String, Object> details = new HashMap<>();
            details.put("mqType", mqType);
            details.put("status", status);
            details.put("healthy", healthy);
            details.put("totalSent", stats.getTotalSent());
            details.put("successSent", stats.getSuccessSent());
            details.put("failedSent", stats.getFailedSent());
            details.put("totalReceived", stats.getTotalReceived());
            details.put("successProcessed", stats.getSuccessProcessed());
            details.put("failedProcessed", stats.getFailedProcessed());
            details.put("currentConnections", stats.getCurrentConnections());
            details.put("maxConnections", stats.getMaxConnections());
            details.put("averageResponseTime", stats.getAverageResponseTime());
            details.put("throughput", stats.getThroughput());
            
            if (healthy) {
                return new HealthResult(true, "QuickMQ is healthy", details);
            } else {
                return new HealthResult(false, "QuickMQ is unhealthy", details);
            }
                
        } catch (Exception e) {
            log.error("QuickMQ健康检查失败", e);
            return new HealthResult(false, "Health check failed: " + e.getMessage(), e.getClass().getSimpleName());
        }
    }
    
    /**
     * 健康检查结果
     */
    public static class HealthResult {
        private final boolean healthy;
        private final String message;
        private final Object details;
        
        public HealthResult(boolean healthy, String message, Object details) {
            this.healthy = healthy;
            this.message = message;
            this.details = details;
        }
        
        public boolean isHealthy() {
            return healthy;
        }
        
        public String getMessage() {
            return message;
        }
        
        public Object getDetails() {
            return details;
        }
    }
} 