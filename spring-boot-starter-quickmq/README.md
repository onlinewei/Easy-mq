# QuickMQ - 统一消息队列接口

[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](https://opensource.org/licenses/Apache-2.0)
[![Java](https://img.shields.io/badge/Java-17+-orange.svg)](https://openjdk.java.net/)
[![Spring Boot](https://img.shields.io/badge/Spring%20Boot-3.2+-green.svg)](https://spring.io/projects/spring-boot)

QuickMQ 是一个开源的 Spring Boot Starter，提供统一的消息队列接口，支持多种 MQ 实现，让您使用同样的代码和注解，不管底层使用哪种 MQ 都能开箱即用。

## ✨ 特性

- 🚀 **统一接口**：提供统一的 API 接口，支持多种 MQ 实现
- 🔧 **开箱即用**：Spring Boot 自动配置，零配置启动
- 📝 **注解驱动**：使用 `@QuickMQListener` 注解轻松创建消息监听器
- 🔄 **多种 MQ 支持**：支持 RabbitMQ、Kafka、RocketMQ、ActiveMQ、Pulsar
- ⚡ **高性能**：支持批量发送、异步处理、连接池等优化
- 🛡️ **企业级特性**：支持消息重试、死信队列、延迟队列、优先级队列
- 📊 **监控集成**：内置监控指标和健康检查
- 🔒 **安全支持**：支持 SSL/TLS、认证、加密等安全特性

## 🏗️ 架构设计

```
┌─────────────────────────────────────────────────────────────┐
│                    QuickMQ Core                            │
├─────────────────────────────────────────────────────────────┤
│  QuickMQTemplate (统一接口)                                │
│  ├── send() - 发送消息                                     │
│  ├── sendToTopic() - 发送主题消息                          │
│  ├── sendDelay() - 发送延迟消息                            │
│  └── sendBatch() - 批量发送                                │
├─────────────────────────────────────────────────────────────┤
│  MessageListener (消息监听器)                              │
│  ├── @QuickMQListener 注解支持                            │
│  ├── 队列监听                                             │
│  ├── 主题监听                                             │
│  └── 消息类型过滤                                         │
├─────────────────────────────────────────────────────────────┤
│  MQ Implementations (MQ 实现)                             │
│  ├── RabbitMQTemplate                                     │
│  ├── KafkaTemplate                                        │
│  ├── RocketMQTemplate                                     │
│  ├── ActiveMQTemplate                                     │
│  └── PulsarTemplate                                       │
└─────────────────────────────────────────────────────────────┘
```

## 🚀 快速开始

### 1. 添加依赖

```xml
<dependency>
    <groupId>com.wei</groupId>
    <artifactId>spring-boot-starter-quickmq</artifactId>
    <version>1.0.0</version>
</dependency>
```

### 2. 配置 MQ 类型

```yaml
quickmq:
  enabled: true
  type: rabbitmq  # 支持：rabbitmq, kafka, rocketmq, activemq, pulsar
  application-name: "my-app"
```

### 3. 发送消息

```java
@Service
public class MessageService {
    
    @Autowired
    private QuickMQTemplate quickMQTemplate;
    
    public void sendMessage() {
        Message message = Message.builder()
            .payload("Hello QuickMQ!")
            .queue("user.notification")
            .messageType("USER_NOTIFICATION")
            .build();
            
        MessageResult result = quickMQTemplate.send(message);
        System.out.println("消息发送结果：" + result.isSuccess());
    }
    
    public void sendDelayMessage() {
        Message message = Message.builder()
            .payload("延迟消息")
            .queue("delay.queue")
            .build();
            
        // 发送延迟5秒的消息
        quickMQTemplate.sendDelay(message, 5000);
    }
    
    public void sendTopicMessage() {
        Message message = Message.builder()
            .payload("主题消息")
            .topic("user.events")
            .routingKey("user.created")
            .build();
            
        quickMQTemplate.sendToTopic("user.events", message);
    }
}
```

### 4. 创建消息监听器

#### 方法级别监听器

```java
@Component
public class UserMessageListener {
    
    @QuickMQListener(
        queues = "user.notification",
        messageTypes = "USER_NOTIFICATION",
        concurrency = 3,
        maxRetries = 3
    )
    public MessageProcessResult handleUserNotification(Message message) {
        System.out.println("收到用户通知：" + message.getPayload());
        
        // 处理消息逻辑
        // ...
        
        return MessageProcessResult.success(message.getMessageId());
    }
    
    @QuickMQListener(
        topics = "user.events",
        routingKeys = "user.created",
        group = "user-event-group"
    )
    public void handleUserCreated(Message message) {
        System.out.println("用户创建事件：" + message.getPayload());
        // 处理逻辑...
    }
}
```

#### 类级别监听器

```java
@Component
@QuickMQListener(
    queues = "order.processing",
    concurrency = 5,
    enableDeadLetter = true,
    deadLetterQueue = "order.dlq"
)
public class OrderMessageListener implements MessageListener {
    
    @Override
    public MessageProcessResult onMessage(Message message) {
        try {
            // 处理订单消息
            processOrder(message);
            return MessageProcessResult.success(message.getMessageId());
            
        } catch (Exception e) {
            return MessageProcessResult.failure(message.getMessageId(), e.getMessage());
        }
    }
    
    private void processOrder(Message message) {
        // 订单处理逻辑
    }
}
```

## ⚙️ 配置说明

### 基础配置

```yaml
quickmq:
  enabled: true                    # 是否启用 QuickMQ
  type: rabbitmq                   # MQ 类型
  application-name: "my-app"       # 应用名称
  instance-id: "${random.uuid}"    # 实例ID
  auto-configuration: true         # 是否启用自动配置
  health-check: true               # 是否启用健康检查
  metrics: true                    # 是否启用指标收集
  tracing: false                   # 是否启用链路追踪
```

### 连接池配置

```yaml
quickmq:
  connection-pool:
    min-connections: 2             # 最小连接数
    max-connections: 10            # 最大连接数
    connection-timeout: 30000      # 连接超时时间（毫秒）
    idle-timeout: 60000           # 空闲超时时间（毫秒）
    max-lifetime: 300000          # 最大生命周期（毫秒）
```

### 重试配置

```yaml
quickmq:
  retry:
    max-attempts: 3                # 最大重试次数
    initial-delay: 1000            # 初始重试延迟（毫秒）
    multiplier: 2.0                # 重试延迟倍数
    max-delay: 60000               # 最大重试延迟（毫秒）
    exponential-backoff: true      # 是否启用指数退避
    strategy: "EXPONENTIAL"        # 重试策略
```

### RabbitMQ 配置

```yaml
quickmq:
  rabbitmq:
    host: "localhost"              # 主机地址
    port: 5672                     # 端口
    virtual-host: "/"              # 虚拟主机
    username: "guest"              # 用户名
    password: "guest"              # 密码
    publisher-confirms: true       # 是否启用发布确认
    publisher-returns: true        # 是否启用发布返回
    dead-letter-enabled: false     # 是否启用死信队列
    delay-enabled: false           # 是否启用延迟队列
    priority-enabled: false        # 是否启用优先级队列
```

### Kafka 配置

```yaml
quickmq:
  kafka:
    bootstrap-servers: "localhost:9092"  # 引导服务器
    client-id: "quickmq-client"          # 客户端ID
    group-id: "quickmq-group"            # 消费者组ID
    enable-auto-commit: false            # 是否启用自动提交
    enable-idempotence: true             # 是否启用幂等性
    acks: "all"                          # 确认机制
    compression-type: "snappy"           # 压缩类型
```

## 🔧 高级特性

### 批量发送

```java
List<Message> messages = Arrays.asList(
    Message.builder().payload("消息1").queue("batch.queue").build(),
    Message.builder().payload("消息2").queue("batch.queue").build(),
    Message.builder().payload("消息3").queue("batch.queue").build()
);

MessageResult result = quickMQTemplate.sendBatch(messages);
```

### 延迟消息

```java
// 发送延迟10秒的消息
quickMQTemplate.sendDelay(message, 10000);

// 发送延迟消息到指定队列
quickMQTemplate.sendDelay("delay.queue", message, 30000);
```

### 主题消息

```java
// 发送到主题
quickMQTemplate.sendToTopic("user.events", message);

// 带路由键的主题消息
Message topicMessage = Message.builder()
    .payload("用户登录")
    .topic("user.events")
    .routingKey("user.login")
    .build();
    
quickMQTemplate.sendToTopic("user.events", topicMessage);
```

### 消息过滤

```java
@QuickMQListener(
    queues = "user.notification",
    messageTypes = {"USER_CREATED", "USER_UPDATED"},
    priority = 1
)
public MessageProcessResult handleUserEvents(Message message) {
    // 只处理用户创建和更新事件
    return MessageProcessResult.success(message.getMessageId());
}
```

## 📊 监控和健康检查

QuickMQ 内置了监控指标和健康检查功能：

### 健康检查端点

```yaml
management:
  endpoints:
    web:
      exposure:
        include: health,metrics,info
  endpoint:
    health:
      show-details: always
```

### 自定义健康检查

```java
@Component
public class QuickMQHealthIndicator implements HealthIndicator {
    
    @Autowired
    private QuickMQTemplate quickMQTemplate;
    
    @Override
    public Health health() {
        try {
            // 检查 MQ 连接状态
            String mqType = quickMQTemplate.getMQType();
            return Health.up()
                .withDetail("mqType", mqType)
                .withDetail("status", "connected")
                .build();
                
        } catch (Exception e) {
            return Health.down()
                .withDetail("error", e.getMessage())
                .build();
        }
    }
}
```

## 🛡️ 安全配置

### SSL/TLS 配置

```yaml
quickmq:
  security:
    ssl-enabled: true
    ssl-protocol: "TLSv1.2"
    key-store-path: "/path/to/keystore.jks"
    key-store-password: "keystore-password"
    trust-store-path: "/path/to/truststore.jks"
    trust-store-password: "truststore-password"
```

### 认证配置

```yaml
quickmq:
  rabbitmq:
    username: "admin"
    password: "admin123"
    
  kafka:
    security-protocol: "SASL_SSL"
    sasl-mechanism: "PLAIN"
    sasl-jaas-config: "org.apache.kafka.common.security.plain.PlainLoginModule required username=\"admin\" password=\"admin123\";"
```

## 🚀 性能优化

### 批量处理

```yaml
quickmq:
  batch:
    enabled: true
    size: 100
    timeout: 1000
    strategy: "SIZE"  # SIZE, TIME, HYBRID
```

### 连接池优化

```yaml
quickmq:
  connection-pool:
    min-connections: 5
    max-connections: 20
    connection-timeout: 15000
    idle-timeout: 30000
```

### 并发配置

```java
@QuickMQListener(
    queues = "high-throughput.queue",
    concurrency = 10,
    max-concurrency = 20,
    prefetch-count = 5
)
public void handleHighThroughput(Message message) {
    // 高吞吐量处理逻辑
}
```

## 📝 最佳实践

### 1. 消息设计

```java
// 使用业务键进行消息去重
Message message = Message.builder()
    .payload(orderData)
    .businessKey("ORDER_" + orderId)
    .messageType("ORDER_CREATED")
    .queue("order.processing")
    .build();
```

### 2. 错误处理

```java
@QuickMQListener(
    queues = "critical.queue",
    maxRetries = 5,
    retryDelay = 2000,
    enableDeadLetter = true
)
public MessageProcessResult handleCriticalMessage(Message message) {
    try {
        // 处理关键业务逻辑
        return MessageProcessResult.success(message.getMessageId());
        
    } catch (Exception e) {
        log.error("处理关键消息失败，消息ID：{}", message.getMessageId(), e);
        
        // 根据异常类型决定是否重试
        if (isRetryableException(e)) {
            return MessageProcessResult.retry(
                message.getMessageId(), 
                e.getMessage(), 
                message.getRetryCount(), 
                5
            );
        } else {
            return MessageProcessResult.failure(message.getMessageId(), e.getMessage());
        }
    }
}
```

### 3. 消息幂等性

```java
@Component
public class IdempotentMessageHandler {
    
    private final Set<String> processedMessages = ConcurrentHashMap.newKeySet();
    
    @QuickMQListener(queues = "order.processing")
    public MessageProcessResult handleOrder(Message message) {
        String messageId = message.getMessageId();
        
        // 检查消息是否已处理
        if (processedMessages.contains(messageId)) {
            log.info("消息已处理，跳过：{}", messageId);
            return MessageProcessResult.success(messageId);
        }
        
        try {
            // 处理订单逻辑
            processOrder(message);
            
            // 记录已处理的消息
            processedMessages.add(messageId);
            
            return MessageProcessResult.success(messageId);
            
        } catch (Exception e) {
            return MessageProcessResult.failure(messageId, e.getMessage());
        }
    }
}
```

## 🔍 故障排除

### 常见问题

1. **连接失败**
   - 检查 MQ 服务是否启动
   - 验证连接配置（主机、端口、用户名、密码）
   - 检查网络连接和防火墙设置

2. **消息发送失败**
   - 检查队列/主题是否存在
   - 验证权限设置
   - 查看错误日志获取详细错误信息

3. **消息消费异常**
   - 检查监听器配置
   - 验证消息格式
   - 查看异常堆栈信息

### 调试模式

```yaml
logging:
  level:
    com.wei.springbootstarterquickmq: DEBUG
    org.springframework.amqp: DEBUG
    org.apache.kafka: DEBUG
```

## 🤝 贡献指南

我们欢迎所有形式的贡献！请查看 [CONTRIBUTING.md](CONTRIBUTING.md) 了解如何参与项目开发。

### 开发环境

- Java 17+
- Maven 3.6+
- Spring Boot 3.2+

### 构建项目

```bash
mvn clean install
```

### 运行测试

```bash
mvn test
```

## 📄 许可证

本项目采用 [Apache License 2.0](LICENSE) 许可证。

## 📞 联系我们

- 项目主页：https://github.com/your-username/QuickMQ
- 问题反馈：https://github.com/your-username/QuickMQ/issues
- 邮箱：your.email@example.com

## 🙏 致谢

感谢所有为这个项目做出贡献的开发者和用户！

---

**QuickMQ** - 让消息队列使用更简单！ 🚀 