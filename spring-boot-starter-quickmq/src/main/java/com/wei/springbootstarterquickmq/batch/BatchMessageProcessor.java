package com.wei.springbootstarterquickmq.batch;

import com.wei.springbootstarterquickmq.annotation.QuickMQListener;
import com.wei.springbootstarterquickmq.listener.MessageListener;
import com.wei.springbootstarterquickmq.listener.MessageProcessResult;
import com.wei.springbootstarterquickmq.model.Message;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 批量消息处理器
 * 实现批量消费功能
 * 
 * @author QuickMQ Team
 * @since 1.0.0
 */
@Slf4j
@Component
public class BatchMessageProcessor {
    
    private final ExecutorService executorService;
    private final ConcurrentHashMap<String, BatchContext> batchContexts;
    private final AtomicLong totalProcessed;
    private final AtomicLong totalBatches;
    
    public BatchMessageProcessor() {
        this.executorService = Executors.newFixedThreadPool(10);
        this.batchContexts = new ConcurrentHashMap<>();
        this.totalProcessed = new AtomicLong(0);
        this.totalBatches = new AtomicLong(0);
    }
    
    /**
     * 处理批量消息
     */
    public BatchProcessResult processBatch(List<Message> messages, MessageListener listener, QuickMQListener annotation) {
        if (messages == null || messages.isEmpty()) {
            return BatchProcessResult.empty();
        }
        
        String batchId = generateBatchId();
        BatchContext context = new BatchContext(batchId, messages.size(), annotation);
        batchContexts.put(batchId, context);
        
        try {
            long startTime = System.currentTimeMillis();
            
            // 根据批量策略处理消息
            BatchProcessResult result;
            String batchStrategy = getBatchStrategy(annotation);
            switch (batchStrategy.toUpperCase()) {
                case "SIZE":
                    result = processBySize(messages, listener, annotation, context);
                    break;
                case "TIME":
                    result = processByTime(messages, listener, annotation, context);
                    break;
                case "HYBRID":
                    result = processByHybrid(messages, listener, annotation, context);
                    break;
                default:
                    result = processBySize(messages, listener, annotation, context);
                    break;
            }
            
            // 更新统计信息
            long processTime = System.currentTimeMillis() - startTime;
            context.setProcessTime(processTime);
            context.setResult(result);
            
            totalProcessed.addAndGet(messages.size());
            totalBatches.incrementAndGet();
            
            log.info("批量消息处理完成，批次ID：{}，消息数量：{}，处理时间：{}ms，成功：{}，失败：{}", 
                batchId, messages.size(), processTime, result.getSuccessCount(), result.getFailureCount());
            
            return result;
            
        } catch (Exception e) {
            log.error("批量消息处理失败，批次ID：{}", batchId, e);
            BatchProcessResult errorResult = BatchProcessResult.failure(batchId, e.getMessage());
            context.setResult(errorResult);
            return errorResult;
        }
    }
    
    /**
     * 获取批量策略
     */
    private String getBatchStrategy(QuickMQListener annotation) {
        // 默认使用SIZE策略，可以通过配置或环境变量设置
        return System.getProperty("quickmq.batch.strategy", "SIZE");
    }
    
    /**
     * 基于大小的批量处理
     */
    private BatchProcessResult processBySize(List<Message> messages, MessageListener listener, 
                                           QuickMQListener annotation, BatchContext context) {
        int batchSize = annotation.batchSize();
        int totalMessages = messages.size();
        int totalBatches = (int) Math.ceil((double) totalMessages / batchSize);
        
        List<Future<MessageProcessResult>> futures = new ArrayList<>();
        List<MessageProcessResult> results = new ArrayList<>();
        
        // 分批处理
        for (int i = 0; i < totalBatches; i++) {
            int fromIndex = i * batchSize;
            int toIndex = Math.min(fromIndex + batchSize, totalMessages);
            List<Message> batch = messages.subList(fromIndex, toIndex);
            
            // 提交批次处理任务
            Future<MessageProcessResult> future = executorService.submit(() -> {
                return processBatchChunk(batch, listener, annotation);
            });
            
            futures.add(future);
        }
        
        // 收集结果
        return collectBatchResults(futures, results, context);
    }
    
    /**
     * 基于时间的批量处理
     */
    private BatchProcessResult processByTime(List<Message> messages, MessageListener listener, 
                                           QuickMQListener annotation, BatchContext context) {
        long batchTimeout = annotation.batchTimeout();
        List<Message> currentBatch = new ArrayList<>();
        List<MessageProcessResult> results = new ArrayList<>();
        
        long startTime = System.currentTimeMillis();
        
        for (Message message : messages) {
            currentBatch.add(message);
            
            // 检查是否达到超时时间
            if (System.currentTimeMillis() - startTime >= batchTimeout) {
                // 处理当前批次
                MessageProcessResult result = processBatchChunk(currentBatch, listener, annotation);
                results.add(result);
                
                // 重置批次
                currentBatch.clear();
                startTime = System.currentTimeMillis();
            }
        }
        
        // 处理剩余消息
        if (!currentBatch.isEmpty()) {
            MessageProcessResult result = processBatchChunk(currentBatch, listener, annotation);
            results.add(result);
        }
        
        // 合并结果
        return mergeBatchResults(results, context);
    }
    
    /**
     * 混合策略批量处理
     */
    private BatchProcessResult processByHybrid(List<Message> messages, MessageListener listener, 
                                             QuickMQListener annotation, BatchContext context) {
        int batchSize = annotation.batchSize();
        long batchTimeout = annotation.batchTimeout();
        List<Message> currentBatch = new ArrayList<>();
        List<MessageProcessResult> results = new ArrayList<>();
        
        long startTime = System.currentTimeMillis();
        
        for (Message message : messages) {
            currentBatch.add(message);
            
            // 检查是否达到批次大小或超时时间
            if (currentBatch.size() >= batchSize || 
                System.currentTimeMillis() - startTime >= batchTimeout) {
                
                // 处理当前批次
                MessageProcessResult result = processBatchChunk(currentBatch, listener, annotation);
                results.add(result);
                
                // 重置批次
                currentBatch.clear();
                startTime = System.currentTimeMillis();
            }
        }
        
        // 处理剩余消息
        if (!currentBatch.isEmpty()) {
            MessageProcessResult result = processBatchChunk(currentBatch, listener, annotation);
            results.add(result);
        }
        
        // 合并结果
        return mergeBatchResults(results, context);
    }
    
    /**
     * 处理批次块
     */
    private MessageProcessResult processBatchChunk(List<Message> batch, MessageListener listener, 
                                                 QuickMQListener annotation) {
        try {
            // 调用监听器的批量处理方法
            if (listener instanceof BatchMessageListener) {
                return ((BatchMessageListener) listener).onBatchMessage(batch);
            } else {
                // 逐个处理消息
                int successCount = 0;
                int failureCount = 0;
                List<String> errors = new ArrayList<>();
                
                for (Message message : batch) {
                    try {
                        MessageProcessResult result = listener.onMessage(message);
                        if (result.getSuccess()) {
                            successCount++;
                        } else {
                            failureCount++;
                            if (result.getErrorDetail() != null) {
                                errors.add(result.getErrorDetail());
                            }
                        }
                    } catch (Exception e) {
                        failureCount++;
                        errors.add(e.getMessage());
                    }
                }
                
                if (failureCount == 0) {
                    return MessageProcessResult.success("batch_" + System.currentTimeMillis(), 
                        String.format("批量处理成功，成功：%d，失败：%d", successCount, failureCount));
                } else {
                    return MessageProcessResult.failure("batch_" + System.currentTimeMillis(), 
                        String.format("批量处理部分失败，成功：%d，失败：%d，错误：%s", 
                            successCount, failureCount, String.join("; ", errors)));
                }
            }
            
        } catch (Exception e) {
            log.error("批次处理失败", e);
            return MessageProcessResult.failure("batch_" + System.currentTimeMillis(), e.getMessage());
        }
    }
    
    /**
     * 收集批量处理结果
     */
    private BatchProcessResult collectBatchResults(List<Future<MessageProcessResult>> futures, 
                                                 List<MessageProcessResult> results, BatchContext context) {
        try {
            int successCount = 0;
            int failureCount = 0;
            List<String> errors = new ArrayList<>();
            
            for (Future<MessageProcessResult> future : futures) {
                try {
                    MessageProcessResult result = future.get(30, TimeUnit.SECONDS);
                    results.add(result);
                    
                    if (result.getSuccess()) {
                        successCount++;
                    } else {
                        failureCount++;
                        if (result.getErrorDetail() != null) {
                            errors.add(result.getErrorDetail());
                        }
                    }
                } catch (Exception e) {
                    failureCount++;
                    errors.add(e.getMessage());
                    log.error("获取批次处理结果失败", e);
                }
            }
            
            return BatchProcessResult.success(context.getBatchId(), successCount, failureCount, 
                String.join("; ", errors));
                
        } catch (Exception e) {
            log.error("收集批量处理结果失败", e);
            return BatchProcessResult.failure(context.getBatchId(), e.getMessage());
        }
    }
    
    /**
     * 合并批量处理结果
     */
    private BatchProcessResult mergeBatchResults(List<MessageProcessResult> results, BatchContext context) {
        int successCount = 0;
        int failureCount = 0;
        List<String> errors = new ArrayList<>();
        
        for (MessageProcessResult result : results) {
            if (result.getSuccess()) {
                successCount++;
            } else {
                failureCount++;
                if (result.getErrorDetail() != null) {
                    errors.add(result.getErrorDetail());
                }
            }
        }
        
        if (failureCount == 0) {
            return BatchProcessResult.success(context.getBatchId(), successCount, failureCount, null);
        } else {
            return BatchProcessResult.success(context.getBatchId(), successCount, failureCount, 
                String.join("; ", errors));
        }
    }
    
    /**
     * 生成批次ID
     */
    private String generateBatchId() {
        return "batch_" + System.currentTimeMillis() + "_" + Thread.currentThread().getId();
    }
    
    /**
     * 获取批次上下文
     */
    public BatchContext getBatchContext(String batchId) {
        return batchContexts.get(batchId);
    }
    
    /**
     * 获取所有批次上下文
     */
    public java.util.Map<String, BatchContext> getAllBatchContexts() {
        return new java.util.HashMap<>(batchContexts);
    }
    
    /**
     * 获取统计信息
     */
    public BatchStatistics getStatistics() {
        return new BatchStatistics(
            totalProcessed.get(),
            totalBatches.get(),
            batchContexts.size()
        );
    }
    
    /**
     * 关闭资源
     */
    public void close() {
        try {
            if (executorService != null) {
                executorService.shutdown();
                if (!executorService.awaitTermination(10, TimeUnit.SECONDS)) {
                    executorService.shutdownNow();
                }
            }
            log.info("批量消息处理器资源已关闭");
        } catch (Exception e) {
            log.error("关闭批量消息处理器资源失败", e);
        }
    }
    
    /**
     * 批量消息监听器接口
     */
    public interface BatchMessageListener extends MessageListener {
        /**
         * 处理批量消息
         */
        MessageProcessResult onBatchMessage(List<Message> messages);
    }
    
    /**
     * 批次上下文
     */
    public static class BatchContext {
        private final String batchId;
        private final int messageCount;
        private final QuickMQListener annotation;
        private final long createTime;
        private long processTime;
        private BatchProcessResult result;
        
        public BatchContext(String batchId, int messageCount, QuickMQListener annotation) {
            this.batchId = batchId;
            this.messageCount = messageCount;
            this.annotation = annotation;
            this.createTime = System.currentTimeMillis();
        }
        
        // Getters and Setters
        public String getBatchId() { return batchId; }
        public int getMessageCount() { return messageCount; }
        public QuickMQListener getAnnotation() { return annotation; }
        public long getCreateTime() { return createTime; }
        public long getProcessTime() { return processTime; }
        public void setProcessTime(long processTime) { this.processTime = processTime; }
        public BatchProcessResult getResult() { return result; }
        public void setResult(BatchProcessResult result) { this.result = result; }
        
        public long getAge() {
            return System.currentTimeMillis() - createTime;
        }
    }
    
    /**
     * 批量处理结果
     */
    public static class BatchProcessResult {
        private final String batchId;
        private final boolean success;
        private final int successCount;
        private final int failureCount;
        private final String errorDetail;
        private final long processTime;
        
        private BatchProcessResult(String batchId, boolean success, int successCount, 
                                 int failureCount, String errorDetail, long processTime) {
            this.batchId = batchId;
            this.success = success;
            this.successCount = successCount;
            this.failureCount = failureCount;
            this.errorDetail = errorDetail;
            this.processTime = processTime;
        }
        
        public static BatchProcessResult empty() {
            return new BatchProcessResult("", true, 0, 0, null, 0);
        }
        
        public static BatchProcessResult success(String batchId, int successCount, int failureCount, String errorDetail) {
            return new BatchProcessResult(batchId, true, successCount, failureCount, errorDetail, System.currentTimeMillis());
        }
        
        public static BatchProcessResult failure(String batchId, String errorDetail) {
            return new BatchProcessResult(batchId, false, 0, 0, errorDetail, System.currentTimeMillis());
        }
        
        // Getters
        public String getBatchId() { return batchId; }
        public boolean isSuccess() { return success; }
        public int getSuccessCount() { return successCount; }
        public int getFailureCount() { return failureCount; }
        public String getErrorDetail() { return errorDetail; }
        public long getProcessTime() { return processTime; }
        public int getTotalCount() { return successCount + failureCount; }
    }
    
    /**
     * 批量处理统计信息
     */
    public static class BatchStatistics {
        private final long totalProcessed;
        private final long totalBatches;
        private final long activeBatches;
        
        public BatchStatistics(long totalProcessed, long totalBatches, long activeBatches) {
            this.totalProcessed = totalProcessed;
            this.totalBatches = totalBatches;
            this.activeBatches = activeBatches;
        }
        
        // Getters
        public long getTotalProcessed() { return totalProcessed; }
        public long getTotalBatches() { return totalBatches; }
        public long getActiveBatches() { return activeBatches; }
        
        public double getAverageBatchSize() {
            return totalBatches > 0 ? (double) totalProcessed / totalBatches : 0.0;
        }
    }
} 