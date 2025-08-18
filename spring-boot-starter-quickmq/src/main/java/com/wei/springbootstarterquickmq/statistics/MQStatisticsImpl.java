package com.wei.springbootstarterquickmq.statistics;

import com.wei.springbootstarterquickmq.core.QuickMQTemplate;
import lombok.Data;
import lombok.extern.slf4j.Slf4j;

import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.ConcurrentHashMap;
import java.util.Map;

/**
 * MQ统计信息实现类
 * 
 * @author QuickMQ Team
 * @since 1.0.0
 */
@Slf4j
@Data
public class MQStatisticsImpl implements QuickMQTemplate.MQStatistics {
    
    // 消息计数
    private final AtomicLong totalSent = new AtomicLong(0);
    private final AtomicLong successSent = new AtomicLong(0);
    private final AtomicLong failedSent = new AtomicLong(0);
    private final AtomicLong totalReceived = new AtomicLong(0);
    private final AtomicLong successProcessed = new AtomicLong(0);
    private final AtomicLong failedProcessed = new AtomicLong(0);
    
    // 连接计数
    private final AtomicInteger currentConnections = new AtomicInteger(0);
    private final AtomicInteger maxConnections = new AtomicInteger(0);
    
    // 响应时间统计
    private final LongAdder totalResponseTime = new LongAdder();
    private final AtomicLong responseCount = new AtomicLong(0);
    private final AtomicLong minResponseTime = new AtomicLong(Long.MAX_VALUE);
    private final AtomicLong maxResponseTime = new AtomicLong(0);
    
    // 吞吐量统计
    private final ConcurrentHashMap<Long, Long> throughputWindow = new ConcurrentHashMap<>();
    private final AtomicLong lastThroughputTime = new AtomicLong(System.currentTimeMillis());
    
    // 错误统计
    private final ConcurrentHashMap<String, AtomicLong> errorCounts = new ConcurrentHashMap<>();
    
    // 队列统计
    private final ConcurrentHashMap<String, AtomicLong> queueMessageCounts = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, AtomicLong> queueErrorCounts = new ConcurrentHashMap<>();
    
    // 主题统计
    private final ConcurrentHashMap<String, AtomicLong> topicMessageCounts = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, AtomicLong> topicErrorCounts = new ConcurrentHashMap<>();
    
    /**
     * 记录消息发送
     */
    public void recordMessageSent(boolean success) {
        totalSent.incrementAndGet();
        if (success) {
            successSent.incrementAndGet();
        } else {
            failedSent.incrementAndGet();
        }
        
        // 更新吞吐量
        updateThroughput();
    }
    
    /**
     * 记录消息接收
     */
    public void recordMessageReceived(boolean success) {
        totalReceived.incrementAndGet();
        if (success) {
            successProcessed.incrementAndGet();
        } else {
            failedProcessed.incrementAndGet();
        }
    }
    
    /**
     * 记录响应时间
     */
    public void recordResponseTime(long responseTime) {
        if (responseTime > 0) {
            totalResponseTime.add(responseTime);
            responseCount.incrementAndGet();
            
            // 更新最小响应时间
            minResponseTime.updateAndGet(current -> Math.min(current, responseTime));
            
            // 更新最大响应时间
            maxResponseTime.updateAndGet(current -> Math.max(current, responseTime));
        }
    }
    
    /**
     * 记录连接变化
     */
    public void recordConnectionChange(int current, int max) {
        currentConnections.set(current);
        maxConnections.updateAndGet(existing -> Math.max(existing, max));
    }
    
    /**
     * 记录错误
     */
    public void recordError(String errorType, String queue, String topic) {
        // 记录错误类型
        errorCounts.computeIfAbsent(errorType, k -> new AtomicLong()).incrementAndGet();
        
        // 记录队列错误
        if (queue != null) {
            queueErrorCounts.computeIfAbsent(queue, k -> new AtomicLong()).incrementAndGet();
        }
        
        // 记录主题错误
        if (topic != null) {
            topicErrorCounts.computeIfAbsent(topic, k -> new AtomicLong()).incrementAndGet();
        }
    }
    
    /**
     * 记录队列消息
     */
    public void recordQueueMessage(String queue, boolean success) {
        if (queue != null) {
            if (success) {
                queueMessageCounts.computeIfAbsent(queue, k -> new AtomicLong()).incrementAndGet();
            } else {
                queueErrorCounts.computeIfAbsent(queue, k -> new AtomicLong()).incrementAndGet();
            }
        }
    }
    
    /**
     * 记录主题消息
     */
    public void recordTopicMessage(String topic, boolean success) {
        if (topic != null) {
            if (success) {
                topicMessageCounts.computeIfAbsent(topic, k -> new AtomicLong()).incrementAndGet();
            } else {
                topicErrorCounts.computeIfAbsent(topic, k -> new AtomicLong()).incrementAndGet();
            }
        }
    }
    
    @Override
    public long getTotalSent() {
        return totalSent.get();
    }
    
    @Override
    public long getSuccessSent() {
        return successSent.get();
    }
    
    @Override
    public long getFailedSent() {
        return failedSent.get();
    }
    
    @Override
    public long getTotalReceived() {
        return totalReceived.get();
    }
    
    @Override
    public long getSuccessProcessed() {
        return successProcessed.get();
    }
    
    @Override
    public long getFailedProcessed() {
        return failedProcessed.get();
    }
    
    @Override
    public int getCurrentConnections() {
        return currentConnections.get();
    }
    
    @Override
    public int getMaxConnections() {
        return maxConnections.get();
    }
    
    @Override
    public double getAverageResponseTime() {
        long count = responseCount.get();
        if (count == 0) {
            return 0.0;
        }
        return (double) totalResponseTime.sum() / count;
    }
    
    @Override
    public double getThroughput() {
        long now = System.currentTimeMillis();
        long lastTime = lastThroughputTime.get();
        long timeDiff = now - lastTime;
        
        if (timeDiff < 1000) { // 小于1秒，返回最近的吞吐量
            return getRecentThroughput();
        }
        
        // 计算当前吞吐量
        long currentTotal = totalSent.get() + totalReceived.get();
        double throughput = (double) currentTotal / (timeDiff / 1000.0);
        
        // 更新吞吐量窗口
        updateThroughputWindow(now, currentTotal);
        
        return throughput;
    }
    
    /**
     * 获取最小响应时间
     */
    public long getMinResponseTime() {
        long min = minResponseTime.get();
        return min == Long.MAX_VALUE ? 0 : min;
    }
    
    /**
     * 获取最大响应时间
     */
    public long getMaxResponseTime() {
        return maxResponseTime.get();
    }
    
    /**
     * 获取错误统计
     */
    public Map<String, Long> getErrorStatistics() {
        Map<String, Long> result = new ConcurrentHashMap<>();
        errorCounts.forEach((errorType, count) -> result.put(errorType, count.get()));
        return result;
    }
    
    /**
     * 获取队列统计
     */
    public Map<String, QueueStatistics> getQueueStatistics() {
        Map<String, QueueStatistics> result = new ConcurrentHashMap<>();
        
        queueMessageCounts.forEach((queue, messageCount) -> {
            QueueStatistics stats = new QueueStatistics();
            stats.setQueueName(queue);
            stats.setMessageCount(messageCount.get());
            stats.setErrorCount(queueErrorCounts.getOrDefault(queue, new AtomicLong(0)).get());
            result.put(queue, stats);
        });
        
        return result;
    }
    
    /**
     * 获取主题统计
     */
    public Map<String, TopicStatistics> getTopicStatistics() {
        Map<String, TopicStatistics> result = new ConcurrentHashMap<>();
        
        topicMessageCounts.forEach((topic, messageCount) -> {
            TopicStatistics stats = new TopicStatistics();
            stats.setTopicName(topic);
            stats.setMessageCount(messageCount.get());
            stats.setErrorCount(topicErrorCounts.getOrDefault(topic, new AtomicLong(0)).get());
            result.put(topic, stats);
        });
        
        return result;
    }
    
    /**
     * 获取成功率
     */
    public double getSuccessRate() {
        long total = totalSent.get() + totalReceived.get();
        if (total == 0) {
            return 100.0;
        }
        
        long success = successSent.get() + successProcessed.get();
        return (double) success / total * 100.0;
    }
    
    /**
     * 获取错误率
     */
    public double getErrorRate() {
        long total = totalSent.get() + totalReceived.get();
        if (total == 0) {
            return 0.0;
        }
        
        long errors = failedSent.get() + failedProcessed.get();
        return (double) errors / total * 100.0;
    }
    
    /**
     * 重置统计信息
     */
    public void reset() {
        totalSent.set(0);
        successSent.set(0);
        failedSent.set(0);
        totalReceived.set(0);
        successProcessed.set(0);
        failedProcessed.set(0);
        
        totalResponseTime.reset();
        responseCount.set(0);
        minResponseTime.set(Long.MAX_VALUE);
        maxResponseTime.set(0);
        
        throughputWindow.clear();
        errorCounts.clear();
        queueMessageCounts.clear();
        queueErrorCounts.clear();
        topicMessageCounts.clear();
        topicErrorCounts.clear();
        
        log.info("统计信息已重置");
    }
    
    /**
     * 更新吞吐量
     */
    private void updateThroughput() {
        long now = System.currentTimeMillis();
        updateThroughputWindow(now, totalSent.get() + totalReceived.get());
    }
    
    /**
     * 更新吞吐量窗口
     */
    private void updateThroughputWindow(long timestamp, long totalCount) {
        long windowKey = timestamp / 1000; // 按秒分窗口
        throughputWindow.put(windowKey, totalCount);
        
        // 清理旧的窗口数据（保留最近60秒）
        long cutoff = windowKey - 60;
        throughputWindow.entrySet().removeIf(entry -> entry.getKey() < cutoff);
        
        lastThroughputTime.set(timestamp);
    }
    
    /**
     * 获取最近的吞吐量
     */
    private double getRecentThroughput() {
        if (throughputWindow.isEmpty()) {
            return 0.0;
        }
        
        long now = System.currentTimeMillis() / 1000;
        Long recentCount = throughputWindow.get(now);
        Long previousCount = throughputWindow.get(now - 1);
        
        if (recentCount != null && previousCount != null) {
            return recentCount - previousCount; // 每秒消息数
        }
        
        return 0.0;
    }
    
    /**
     * 获取统计信息摘要
     */
    public String getSummary() {
        return String.format(
            "MQ Statistics Summary:\n" +
            "  Messages: Sent=%d (Success=%d, Failed=%d), Received=%d (Success=%d, Failed=%d)\n" +
            "  Success Rate: %.2f%%\n" +
            "  Error Rate: %.2f%%\n" +
            "  Response Time: Avg=%.2fms, Min=%dms, Max=%dms\n" +
            "  Throughput: %.2f msg/s\n" +
            "  Connections: Current=%d, Max=%d",
            getTotalSent(), getSuccessSent(), getFailedSent(),
            getTotalReceived(), getSuccessProcessed(), getFailedProcessed(),
            getSuccessRate(), getErrorRate(),
            getAverageResponseTime(), getMinResponseTime(), getMaxResponseTime(),
            getThroughput(),
            getCurrentConnections(), getMaxConnections()
        );
    }
    
    /**
     * 队列统计信息
     */
    @Data
    public static class QueueStatistics {
        private String queueName;
        private long messageCount;
        private long errorCount;
        
        public double getSuccessRate() {
            long total = messageCount + errorCount;
            return total == 0 ? 100.0 : (double) messageCount / total * 100.0;
        }
    }
    
    /**
     * 主题统计信息
     */
    @Data
    public static class TopicStatistics {
        private String topicName;
        private long messageCount;
        private long errorCount;
        
        public double getSuccessRate() {
            long total = messageCount + errorCount;
            return total == 0 ? 100.0 : (double) messageCount / total * 100.0;
        }
    }
} 