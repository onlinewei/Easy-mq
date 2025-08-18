# QuickMQ - 统一消息队列接口

[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](https://opensource.org/licenses/Apache-2.0)
[![Java](https://img.shields.io/badge/Java-17+-orange.svg)](https://openjdk.java.net/)
[![Spring Boot](https://img.shields.io/badge/Spring%20Boot-3.2+-green.svg)](https://spring.io/projects/spring-boot)
[![Maven](https://img.shields.io/badge/Maven-3.6+-red.svg)](https://maven.apache.org/)

## 🎯 项目简介

QuickMQ 是一个开源的 Spring Boot Starter 项目，旨在解决企业级应用中消息队列使用复杂、切换困难的问题。它提供统一的消息队列接口，支持多种 MQ 实现，让您使用同样的代码和注解，不管底层使用哪种 MQ 都能开箱即用。

### 🌟 核心价值
- **统一接口**：一套API支持多种MQ，降低学习成本
- **无缝切换**：配置文件中修改MQ类型，代码无需改动
- **开箱即用**：Spring Boot自动配置，零代码启动
- **企业级特性**：支持消息重试、死信队列、延迟队列等高级功能

## ✨ 核心特性

- 🚀 **统一接口**：提供统一的 API 接口，支持多种 MQ 实现
- 🔧 **开箱即用**：Spring Boot 自动配置，零配置启动
- 📝 **注解驱动**：使用 `@QuickMQListener` 注解轻松创建消息监听器
- 🔄 **多种 MQ 支持**：支持 RabbitMQ、Kafka、RocketMQ、ActiveMQ、Pulsar
- ⚡ **高性能**：支持批量发送、异步处理、连接池等优化
- 🛡️ **企业级特性**：支持消息重试、死信队列、延迟队列、优先级队列
- 📊 **监控集成**：内置监控指标和健康检查
- 🔒 **安全支持**：支持 SSL/TLS、认证、加密等安全特性

## 🏗️ 项目结构

```
QuickMQ/
├── spring-boot-starter-quickmq/          # Spring Boot Starter 模块
│   ├── src/main/java/
│   │   └── com/wei/springbootstarterquickmq/
│   │       ├── annotation/              # 注解定义
│   │       │   └── QuickMQListener.java
│   │       ├── autoconfigure/           # 自动配置
│   │       │   └── QuickMQAutoConfiguration.java
│   │       ├── config/                  # 配置类
│   │       │   └── QuickMQProperties.java
│   │       ├── core/                    # 核心接口
│   │       │   └── QuickMQTemplate.java
│   │       ├── factory/                 # 工厂类
│   │       │   └── QuickMQTemplateFactory.java
│   │       ├── impl/                    # MQ 实现
│   │       │   ├── RabbitMQTemplate.java
│   │       │   ├── KafkaTemplateImpl.java
│   │       │   ├── RocketMQTemplate.java
│   │       │   ├── ActiveMQTemplate.java
│   │       │   └── PulsarTemplate.java
│   │       ├── listener/                # 监听器相关
│   │       │   ├── MessageListener.java
│   │       │   ├── MessageProcessResult.java
│   │       │   ├── QuickMQListenerProcessor.java
│   │       │   └── MessageListenerRegistry.java
│   │       ├── model/                   # 数据模型
│   │       │   ├── Message.java
│   │       │   └── MessageResult.java
│   │       ├── retry/                   # 重试机制
│   │       │   ├── MessageRetryProcessor.java
│   │       │   └── RetryPolicyImpl.java
│   │       ├── statistics/              # 统计监控
│   │       │   └── MQStatisticsImpl.java
│   │       ├── health/                  # 健康检查
│   │       │   └── QuickMQHealthIndicator.java
│   │       ├── batch/                   # 批量处理
│   │       │   └── BatchMessageProcessor.java
│   │       ├── example/                 # 使用示例
│   │       │   └── QuickMQExample.java
│   │       └── SpringBootStarterQuickmqApplication.java
│   ├── src/main/resources/
│   │   ├── META-INF/
│   │   │   ├── spring.factories        # Spring Boot 自动配置
│   │   │   └── spring-configuration-metadata.json
│   │   ├── application-quickmq.yml     # 配置示例
│   │   └── application.properties      # 基础配置
│   ├── pom.xml                         # Maven 配置
│   └── README.md                       # 详细文档
└── README.md                           # 项目总览
```

## 🚀 快速开始

### 1. 环境要求

- **Java**: 17+
- **Spring Boot**: 3.2+
- **Maven**: 3.6+
- **IDE**: IntelliJ IDEA 或 Eclipse

### 2. 克隆项目

```bash
git clone https://github.com/your-username/QuickMQ.git
cd QuickMQ
```

### 3. 构建项目

```bash
mvn clean install
```

### 4. 运行示例

```bash
cd spring-boot-starter-quickmq
mvn spring-boot:run
```

## 📖 详细使用文档

### 1. 依赖配置

#### Maven 依赖

```xml
<dependency>
    <groupId>com.wei</groupId>
    <artifactId>spring-boot-starter-quickmq</artifactId>
    <version>1.0.0</version>
</dependency>
```

#### Gradle 依赖

```gradle
implementation 'com.wei:spring-boot-starter-quickmq:1.0.0'
```

### 2. 基础配置

#### 2.1 配置文件 (application.yml)

```yaml
quickmq:
  # 选择MQ类型
  type: rabbitmq  # 支持: rabbitmq, kafka, rocketmq, activemq, pulsar
  
  # RabbitMQ 配置
  rabbitmq:
    host: localhost
    port: 5672
    username: guest
    password: guest
    virtual-host: /
    
  # Kafka 配置
  kafka:
    bootstrap-servers: localhost:9092
    producer:
      key-serializer: org.apache.kafka.common.serialization.StringSerializer
      value-serializer: org.apache.kafka.common.serialization.StringSerializer
    consumer:
      group-id: quickmq-group
      auto-offset-reset: earliest
      
  # RocketMQ 配置
  rocketmq:
    name-server: localhost:9876
    producer-group: quickmq-producer-group
    consumer-group: quickmq-consumer-group
    
  # ActiveMQ 配置
  activemq:
    broker-url: tcp://localhost:61616
    username: admin
    password: admin
    
  # Pulsar 配置
  pulsar:
    service-url: pulsar://localhost:6650
    admin-url: http://localhost:8080
    tenant: public
    namespace: default
```

#### 2.2 配置属性类

```java
@ConfigurationProperties(prefix = "quickmq")
@Data
public class QuickMQProperties {
    private String type = "rabbitmq";
    private RabbitMQ rabbitmq = new RabbitMQ();
    private Kafka kafka = new Kafka();
    private RocketMQ rocketmq = new RocketMQ();
    private ActiveMQ activemq = new ActiveMQ();
    private Pulsar pulsar = new Pulsar();
    
    // 各种MQ的具体配置类...
}
```

### 3. 核心API使用

#### 3.1 消息发送

```java
@Service
public class MessageService {
    
    @Autowired
    private QuickMQTemplate quickMQTemplate;
    
    // 基础发送
    public void sendMessage() {
        Message message = Message.builder()
            .messageId(UUID.randomUUID().toString())
            .topic("user.events")
            .payload("用户注册成功")
            .build();
            
        MessageResult result = quickMQTemplate.send(message);
        if (result.isSuccess()) {
            log.info("消息发送成功: {}", result.getMessageId());
        }
    }
    
    // 发送到指定队列
    public void sendToQueue() {
        Message message = Message.builder()
            .messageId(UUID.randomUUID().toString())
            .queue("user.queue")
            .payload("用户数据")
            .build();
            
        quickMQTemplate.send("user.queue", message);
    }
    
    // 延迟发送
    public void sendDelay() {
        Message message = Message.builder()
            .messageId(UUID.randomUUID().toString())
            .topic("reminder")
            .payload("提醒消息")
            .build();
            
        quickMQTemplate.sendDelay(message, 60000); // 1分钟后发送
    }
    
    // 批量发送
    public void sendBatch() {
        List<Message> messages = Arrays.asList(
            Message.builder().messageId("1").topic("batch").payload("消息1").build(),
            Message.builder().messageId("2").topic("batch").payload("消息2").build()
        );
        
        quickMQTemplate.sendBatch(messages);
    }
    
    // 异步发送
    public void sendAsync() {
        Message message = Message.builder()
            .messageId(UUID.randomUUID().toString())
            .topic("async")
            .payload("异步消息")
            .build();
            
        CompletableFuture<MessageResult> future = quickMQTemplate.sendAsync(message);
        future.thenAccept(result -> {
            if (result.isSuccess()) {
                log.info("异步消息发送成功");
            }
        });
    }
}
```

#### 3.2 消息监听

```java
@Component
public class UserMessageListener {
    
    // 基础监听器
    @QuickMQListener(topic = "user.events")
    public MessageProcessResult handleUserEvent(Message message) {
        try {
            log.info("收到用户事件: {}", message.getPayload());
            
            // 处理业务逻辑
            processUserEvent(message);
            
            return MessageProcessResult.success();
        } catch (Exception e) {
            log.error("处理用户事件失败", e);
            return MessageProcessResult.failure(e.getMessage());
        }
    }
    
    // 队列监听器
    @QuickMQListener(queue = "user.queue")
    public MessageProcessResult handleUserQueue(Message message) {
        log.info("收到队列消息: {}", message.getPayload());
        return MessageProcessResult.success();
    }
    
    // 带重试的监听器
    @QuickMQListener(
        topic = "user.orders",
        retryPolicy = @RetryPolicy(
            maxAttempts = 3,
            initialDelay = 1000,
            multiplier = 2.0,
            maxDelay = 10000
        )
    )
    public MessageProcessResult handleUserOrder(Message message) {
        log.info("处理用户订单: {}", message.getPayload());
        return MessageProcessResult.success();
    }
    
    // 批量消息监听器
    @QuickMQListener(
        topic = "batch.messages",
        batchSize = 100,
        batchTimeout = 5000
    )
    public MessageProcessResult handleBatchMessages(List<Message> messages) {
        log.info("收到批量消息，数量: {}", messages.size());
        
        for (Message message : messages) {
            processMessage(message);
        }
        
        return MessageProcessResult.success();
    }
}
```

#### 3.3 高级特性

```java
@Service
public class AdvancedMessageService {
    
    @Autowired
    private QuickMQTemplate quickMQTemplate;
    
    // 优先级消息
    public void sendPriorityMessage() {
        Message message = Message.builder()
            .messageId(UUID.randomUUID().toString())
            .topic("priority")
            .payload("高优先级消息")
            .priority(9) // 0-9，9为最高优先级
            .build();
            
        quickMQTemplate.sendWithPriority(message, 9);
    }
    
    // TTL消息
    public void sendTTLMessage() {
        Message message = Message.builder()
            .messageId(UUID.randomUUID().toString())
            .topic("ttl")
            .payload("TTL消息")
            .build();
            
        quickMQTemplate.sendWithTTL(message, 30000); // 30秒过期
    }
    
    // 带标签的消息
    public void sendTaggedMessage() {
        Message message = Message.builder()
            .messageId(UUID.randomUUID().toString())
            .topic("tagged")
            .payload("带标签的消息")
            .build();
            
        Map<String, String> tags = Map.of("type", "notification", "level", "info");
        quickMQTemplate.sendWithTags(message, tags);
    }
    
    // 事务消息
    public void sendTransactionMessage() {
        List<Message> messages = Arrays.asList(
            Message.builder().messageId("1").topic("tx").payload("事务消息1").build(),
            Message.builder().messageId("2").topic("tx").payload("事务消息2").build()
        );
        
        quickMQTemplate.sendInTransaction(messages, true);
    }
    
    // 死信队列
    public void sendToDeadLetter() {
        Message message = Message.builder()
            .messageId(UUID.randomUUID().toString())
            .topic("deadletter")
            .payload("死信消息")
            .build();
            
        quickMQTemplate.sendToDeadLetter(message, "处理失败", 3);
    }
}
```

### 4. 配置详解

#### 4.1 RabbitMQ 配置

```yaml
quickmq:
  rabbitmq:
    # 连接配置
    host: localhost
    port: 5672
    username: guest
    password: guest
    virtual-host: /
    
    # 连接池配置
    connection-timeout: 30000
    channel-checkout-timeout: 20000
    requested-heart-beat: 60
    requested-channel-max: 2000
    connection-limit: 100
    channel-limit: 1000
    
    # 消息配置
    default-exchange: ""
    default-routing-key: ""
    
    # 消费者配置
    consumer-instance-name: "quickmq-consumer"
    consume-timeout: 30000
    prefetch-count: 250
    default-requeue-rejected: true
```

#### 4.2 Kafka 配置

```yaml
quickmq:
  kafka:
    # 服务器配置
    bootstrap-servers: localhost:9092
    
    # 生产者配置
    producer:
      key-serializer: org.apache.kafka.common.serialization.StringSerializer
      value-serializer: org.apache.kafka.common.serialization.StringSerializer
      acks: all
      retries: 3
      batch-size: 16384
      linger-ms: 1
      buffer-memory: 33554432
      
    # 消费者配置
    consumer:
      group-id: quickmq-group
      auto-offset-reset: earliest
      enable-auto-commit: true
      auto-commit-interval-ms: 1000
      session-timeout-ms: 30000
      max-poll-records: 500
      max-poll-interval-ms: 300000
      poll-timeout-ms: 3000
```

#### 4.3 RocketMQ 配置

```yaml
quickmq:
  rocketmq:
    # 服务器配置
    name-server: localhost:9876
    
    # 生产者配置
    producer-group: quickmq-producer-group
    producer-instance-name: "quickmq-producer"
    retry-times-when-send-failed: 2
    retry-times-when-send-async-failed: 2
    compress-msg-body-over-howmuch: 4096
    max-message-size: 4194304
    send-msg-timeout: 3000
    vip-channel-enabled: false
    enable-transactions: false
    
    # 消费者配置
    consumer-group: quickmq-consumer-group
    consumer-instance-name: "quickmq-consumer"
    consume-timeout: 15
    pull-batch-size: 10
    pull-interval: 0
    max-reconsume-times: 16
    suspend-current-queue-time-millis: 1000
```

#### 4.4 ActiveMQ 配置

```yaml
quickmq:
  activemq:
    # 连接配置
    broker-url: tcp://localhost:61616
    username: admin
    password: admin
    client-id: "quickmq-client"
    
    # 消息配置
    persistent: true
    transacted: false
    acknowledge-mode: "AUTO_ACKNOWLEDGE"
    
    # 连接池配置
    max-connections: 10
    maximum-active-session-per-connection: 100
    
    # 消息配置
    delivery-mode: 2  # PERSISTENT
    priority: 4
    time-to-live: 0
    
    # 重试配置
    initial-redelivery-delay: 1000
    redelivery-delay: 1000
    maximum-redeliveries: 6
    back-off-multiplier: 5.0
    maximum-redelivery-delay: 60000
    use-exponential-back-off: true
```

#### 4.5 Pulsar 配置

```yaml
quickmq:
  pulsar:
    # 服务器配置
    service-url: pulsar://localhost:6650
    admin-url: http://localhost:8080
    tenant: public
    namespace: default
    
    # 认证配置
    authentication-enabled: false
    authentication-plugin-class-name: ""
    authentication-parameters: ""
    
    # TLS配置
    tls-enabled: false
    tls-trust-certs-file-path: ""
    tls-allow-insecure-connection: false
    tls-hostname-verification-enabled: false
    
    # 客户端配置
    connection-timeout-ms: 10000
    operation-timeout-ms: 30000
    keep-alive-interval-ms: 30000
    max-lookup-request: 50000
    
    # 生产者配置
    producer-name: "quickmq-producer"
    send-timeout-ms: 30000
    max-pending-messages: 1000
    batching-max-publish-delay-ms: 10
    batching-max-messages: 1000
    compression-type: ""
    block-if-queue-full: true
    enable-batching: true
    
    # 消费者配置
    receiver-queue-size: 1000
    ack-timeout-ms: 0
    max-redeliver-count: 0
    dead-letter-topic: ""
    enable-retry: true
```

### 5. 监控和健康检查

#### 5.1 健康检查

```java
@Component
public class CustomHealthIndicator {
    
    @Autowired
    private QuickMQTemplate quickMQTemplate;
    
    @EventListener
    public void onHealthCheck(HealthCheckEvent event) {
        if (quickMQTemplate.isHealthy()) {
            log.info("MQ连接健康");
        } else {
            log.warn("MQ连接异常");
        }
    }
}
```

#### 5.2 统计信息

```java
@Service
public class StatisticsService {
    
    @Autowired
    private QuickMQTemplate quickMQTemplate;
    
    public void getStatistics() {
        MQStatistics statistics = quickMQTemplate.getStatistics();
        
        log.info("消息发送统计: {}", statistics.getMessageSentCount());
        log.info("消息接收统计: {}", statistics.getMessageReceivedCount());
        log.info("平均响应时间: {}ms", statistics.getAverageResponseTime());
        log.info("连接状态: {}", statistics.getConnectionStatus());
    }
}
```

### 6. 错误处理和重试

#### 6.1 自定义重试策略

```java
@Component
public class CustomRetryPolicy implements QuickMQTemplate.RetryPolicy {
    
    @Override
    public boolean shouldRetry(Exception exception, int attemptCount) {
        // 自定义重试逻辑
        if (exception instanceof NetworkException) {
            return attemptCount < 5;
        }
        return attemptCount < 3;
    }
    
    @Override
    public long getDelay(int attemptCount) {
        // 指数退避
        return (long) Math.pow(2, attemptCount) * 1000;
    }
}
```

#### 6.2 异常处理

```java
@ControllerAdvice
public class MQExceptionHandler {
    
    @ExceptionHandler(MQException.class)
    public ResponseEntity<String> handleMQException(MQException e) {
        log.error("MQ异常: {}", e.getMessage(), e);
        return ResponseEntity.status(500).body("消息队列异常");
    }
    
    @ExceptionHandler(MessageProcessingException.class)
    public ResponseEntity<String> handleMessageProcessingException(MessageProcessingException e) {
        log.error("消息处理异常: {}", e.getMessage(), e);
        return ResponseEntity.status(500).body("消息处理失败");
    }
}
```

### 7. 测试

#### 7.1 单元测试

```java
@SpringBootTest
class QuickMQTemplateTest {
    
    @Autowired
    private QuickMQTemplate quickMQTemplate;
    
    @Test
    void testSendMessage() {
        Message message = Message.builder()
            .messageId("test-1")
            .topic("test.topic")
            .payload("测试消息")
            .build();
            
        MessageResult result = quickMQTemplate.send(message);
        assertTrue(result.isSuccess());
    }
    
    @Test
    void testSendBatch() {
        List<Message> messages = Arrays.asList(
            Message.builder().messageId("1").topic("test").payload("消息1").build(),
            Message.builder().messageId("2").topic("test").payload("消息2").build()
        );
        
        MessageResult result = quickMQTemplate.sendBatch(messages);
        assertTrue(result.isSuccess());
        assertEquals(2, result.getBatchCount());
    }
}
```

#### 7.2 集成测试

```java
@SpringBootTest
@TestPropertySource(properties = {
    "quickmq.type=rabbitmq",
    "quickmq.rabbitmq.host=localhost",
    "quickmq.rabbitmq.port=5672"
})
class QuickMQIntegrationTest {
    
    @Autowired
    private QuickMQTemplate quickMQTemplate;
    
    @Test
    void testEndToEnd() throws InterruptedException {
        // 发送消息
        Message message = Message.builder()
            .messageId("integration-test")
            .topic("integration.topic")
            .payload("集成测试消息")
            .build();
            
        MessageResult result = quickMQTemplate.send(message);
        assertTrue(result.isSuccess());
        
        // 等待消息被消费
        Thread.sleep(1000);
    }
}
```

## 🔧 技术栈

- **Java 17+** - 基础语言
- **Spring Boot 3.2+** - 应用框架
- **Spring Boot Starter** - 自动配置
- **Maven** - 构建工具
- **Lombok** - 代码简化
- **Jackson** - JSON 处理
- **Spring Retry** - 重试机制
- **Spring Boot Actuator** - 监控和健康检查

## 🎯 支持的 MQ

| MQ 类型 | 状态 | 特性支持 | 配置复杂度 |
|---------|------|----------|------------|
| RabbitMQ | ✅ 完整支持 | 队列、主题、延迟、死信、优先级、事务 | 低 |
| Kafka | 🚧 基础支持 | 主题、分区、消费者组、批量处理 | 中 |
| RocketMQ | 🚧 基础支持 | 主题、生产者组、消费者组、事务 | 中 |
| ActiveMQ | 🚧 基础支持 | 队列、主题、持久化、JMS | 低 |
| Pulsar | 🚧 基础支持 | 主题、租户、命名空间、多租户 | 高 |

## 🚀 性能优化

### 1. 连接池配置

```yaml
quickmq:
  rabbitmq:
    # 连接池优化
    connection-limit: 100
    channel-limit: 1000
    channel-checkout-timeout: 20000
```

### 2. 批量处理

```java
// 批量发送优化
@QuickMQListener(
    topic = "batch.messages",
    batchSize = 100,
    batchTimeout = 5000
)
public MessageProcessResult handleBatchMessages(List<Message> messages) {
    // 批量处理逻辑
    return MessageProcessResult.success();
}
```

### 3. 异步处理

```java
// 异步发送
CompletableFuture<MessageResult> future = quickMQTemplate.sendAsync(message);
future.thenAccept(result -> {
    // 异步处理结果
});
```

## 🔒 安全配置

### 1. SSL/TLS 配置

```yaml
quickmq:
  rabbitmq:
    ssl:
      enabled: true
      key-store: /path/to/keystore.jks
      key-store-password: password
      trust-store: /path/to/truststore.jks
      trust-store-password: password
```

### 2. 认证配置

```yaml
quickmq:
  rabbitmq:
    username: admin
    password: secure-password
    virtual-host: /secure
```

## 📊 监控和告警

### 1. 健康检查端点

```yaml
management:
  endpoints:
    web:
      exposure:
        include: health,info,metrics
  endpoint:
    health:
      show-details: always
```

### 2. 自定义指标

```java
@Component
public class CustomMetrics {
    
    private final MeterRegistry meterRegistry;
    
    public CustomMetrics(MeterRegistry meterRegistry) {
        this.meterRegistry = meterRegistry;
    }
    
    public void recordMessageProcessed(String topic, long duration) {
        Timer.Sample sample = Timer.start(meterRegistry);
        sample.stop(Timer.builder("quickmq.message.processing")
            .tag("topic", topic)
            .register(meterRegistry));
    }
}
```

## 🐛 常见问题

### 1. 连接失败

**问题**: 无法连接到MQ服务器
**解决方案**: 
- 检查MQ服务是否启动
- 验证连接参数（主机、端口、用户名、密码）
- 检查网络连接和防火墙设置

### 2. 消息丢失

**问题**: 消息发送成功但消费者未收到
**解决方案**:
- 检查消费者配置（消费者组、主题订阅）
- 验证消息路由规则
- 检查消费者是否正常启动

### 3. 性能问题

**问题**: 消息处理速度慢
**解决方案**:
- 调整连接池大小
- 启用批量处理
- 使用异步发送
- 优化消费者配置


### 开发环境

- Java 17+
- Maven 3.6+
- Spring Boot 3.2+
- IDE: IntelliJ IDEA 或 Eclipse

---

**QuickMQ** - 让消息队列使用更简单！ 🚀

如果这个项目对您有帮助，请给我们一个 ⭐ Star！
