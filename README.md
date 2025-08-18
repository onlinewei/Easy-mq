# QuickMQ - 统一消息队列接口

QuickMQ 是一个基于 Spring Boot 的统一消息队列 Starter，用同一套 API 与注解即可在 RabbitMQ、Kafka、RocketMQ、ActiveMQ、Pulsar 之间切换，开箱即用，降低接入与迁移成本。只需阅读本文件即可完成集成与使用。

## ✨ 特性概览
- **统一接口**：同一套 `QuickMQTemplate` 与 `@QuickMQListener`
- **即插即用**：自动配置，零样板代码
- **多 MQ 支持**：RabbitMQ / Kafka / RocketMQ / ActiveMQ / Pulsar
- **企业能力**：重试、延迟、死信、优先级、批量、监控与健康检查
- **可观测性**：兼容 Spring Boot Actuator 指标与健康检查

---

## 🧩 使用方式

### 1) 引入依赖
```xml
<dependency>
	<groupId>com.wei</groupId>
	<artifactId>spring-boot-starter-quickmq</artifactId>
	<version>1.0.0</version>
</dependency>
```

### 2) 发送消息（最常用）
```java
@Service
public class MessageService {
	@Autowired
	private QuickMQTemplate quickMQTemplate;

	public void send() {
		Message message = Message.builder()
			.payload("Hello QuickMQ!")
			.queue("user.notification")
			.messageType("USER_NOTIFICATION")
			.build();
		quickMQTemplate.send(message);
	}
}
```

### 3) 延迟、主题与批量
```java
// 延迟发送（5秒）
quickMQTemplate.sendDelay(message, 5000);

// 主题消息（带路由键）
Message topicMessage = Message.builder()
	.payload("用户创建事件")
	.topic("user.events")
	.routingKey("user.created")
	.build();
quickMQTemplate.sendToTopic("user.events", topicMessage);

// 批量发送
List<Message> messages = Arrays.asList(
	Message.builder().payload("消息1").queue("batch.queue").build(),
	Message.builder().payload("消息2").queue("batch.queue").build()
);
quickMQTemplate.sendBatch(messages);
```

### 4) 创建监听器（方法级）
```java
@Component
public class UserMessageListener {
	@QuickMQListener(
		queues = "user.notification",
		messageTypes = "USER_NOTIFICATION",
		concurrency = 3,
		maxRetries = 3
	)
	public MessageProcessResult handle(Message message) {
		// 处理业务...
		return MessageProcessResult.success(message.getMessageId());
	}
}
```

### 5) 创建监听器（类级，支持死信）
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
			// 订单处理...
			process(message);
			return MessageProcessResult.success(message.getMessageId());
		} catch (Exception e) {
			return MessageProcessResult.failure(message.getMessageId(), e.getMessage());
		}
	}

	private void process(Message message) {
		// 订单处理逻辑
	}
}
```

### 6) 常用返回结果
```java
// 成功
MessageProcessResult.success(message.getMessageId());
// 失败
MessageProcessResult.failure(message.getMessageId(), "错误原因");
// 重试（可结合异常类型决定是否重试）
MessageProcessResult.retry(message.getMessageId(), "暂时性错误", message.getRetryCount(), 3);
```

### 7) 注解关键参数速览
- **queues/topics**: 指定队列或主题
- **routingKeys**: 主题路由键（如 Kafka/RabbitMQ 主题）
- **messageTypes**: 业务消息类型过滤
- **group**: 消费者组（Kafka/RocketMQ 等）
- **concurrency / maxConcurrency**: 并发与最大并发
- **prefetchCount**: 预取（与高吞吐相关）
- **maxRetries / retryDelay**: 最大重试次数与重试间隔
- **enableDeadLetter / deadLetterQueue**: 死信能力

---

## ⚙️ 配置

### 最小必需配置（保持不变）
```yaml
quickmq:
  enabled: true
  type: rabbitmq   # 支持：rabbitmq, kafka, rocketmq, activemq, pulsar
  application-name: "my-app"
```

### 连接池与重试
```yaml
quickmq:
  connection-pool:
    min-connections: 2
    max-connections: 10
    connection-timeout: 30000
    idle-timeout: 60000
    max-lifetime: 300000

  retry:
    max-attempts: 3
    initial-delay: 1000
    multiplier: 2.0
    max-delay: 60000
    exponential-backoff: true
    strategy: "EXPONENTIAL"
```

### 安全与监控
```yaml
quickmq:
  security:
    ssl-enabled: false
    ssl-protocol: "TLSv1.2"
    authentication-enabled: false
    encryption-enabled: false

  monitoring:
    jmx-enabled: false
    web-enabled: false
    prometheus-enabled: false
    grafana-enabled: false
```

### RabbitMQ 配置（常用）
```yaml
quickmq:
  rabbitmq:
    host: "localhost"
    port: 5672
    virtual-host: "/"
    username: "guest"
    password: "guest"
    connection-timeout: 30000
    channel-rpc-timeout: 10000
    publisher-confirms: true
    publisher-returns: true
    consumer-ack: true
    prefetch-count: 1
    dead-letter-enabled: false
    dead-letter-exchange: "dlx"
    dead-letter-routing-key: "dlq"
    delay-enabled: false
    delay-exchange: "delay"
    priority-enabled: false
    max-priority: 10
```

### Kafka 配置（常用）
```yaml
quickmq:
  kafka:
    bootstrap-servers: "localhost:9092"
    client-id: "quickmq-kafka-client"
    group-id: "quickmq-kafka-group"
    enable-auto-commit: false
    auto-commit-interval: 1000
    session-timeout: 30000
    heartbeat-interval: 3000
    partition-assignment-strategy: "org.apache.kafka.clients.consumer.RangeAssignor"
    enable-idempotence: true
    acks: "all"
    retries: 3
    batch-size: 16384
    buffer-memory: 33554432
    compression-type: "snappy"
    enable-transactions: false
    transaction-timeout: 60000
```

### RocketMQ 配置（常用）
```yaml
quickmq:
  rocketmq:
    name-server: "localhost:9876"
    producer-group: "quickmq-producer-group"
    consumer-group: "quickmq-consumer-group"
    instance-name: "quickmq-instance"
    vip-channel-enabled: false
    message-trace-enabled: false
```

### ActiveMQ 配置（常用）
```yaml
quickmq:
  activemq:
    broker-url: "tcp://localhost:61616"
    username: "admin"
    password: "admin"
    client-id: "quickmq-activemq-client"
    persistent: true
    transacted: false
    acknowledge-mode: "AUTO_ACKNOWLEDGE"
```

### Pulsar 配置（常用）
```yaml
quickmq:
  pulsar:
    service-url: "pulsar://localhost:6650"
    admin-url: "http://localhost:8080"
    tenant: "public"
    namespace: "default"
    authentication-enabled: false
    tls-enabled: false
```

### 日志级别（调试）
```yaml
logging:
  level:
    com.wei.springbootstarterquickmq: DEBUG
    org.springframework.amqp: INFO
    org.apache.kafka: INFO
    org.apache.rocketmq: INFO
    org.apache.activemq: INFO
    org.apache.pulsar: INFO
```

### Actuator 健康检查与指标（可选）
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

---

## 🧱 核心模型与接口

### Message（消息模型）
```java
Message message = Message.builder()
	.payload(payloadObject)        // 业务载荷
	.queue("queue.name")          // 或 .topic("topic.name")
	.routingKey("user.created")   // 可选，主题路由键
	.messageType("ORDER_CREATED") // 业务消息类型
	.businessKey("ORDER_123")     // 幂等/去重业务键
	.build();
```

### MessageResult（发送结果）
```java
MessageResult result = quickMQTemplate.send(message);
boolean ok = result.isSuccess();
String mid = result.getMessageId();
String err = result.getErrorMessage();
```

### QuickMQTemplate（常用方法）
- `send(Message)`: 发送到队列
- `sendToTopic(String topic, Message)`: 发送主题消息
- `sendDelay(Message, long delayMs)`: 延迟发送
- `sendBatch(List<Message>)`: 批量发送

---

## 🔍 常见问题（FAQ）
1. 连接失败：检查 MQ 服务是否启动；主机、端口、用户名、密码是否正确；网络与防火墙配置
2. 消息发送失败：检查队列/主题是否存在、权限是否正确；查看应用日志
3. 消费异常：检查监听器注解参数（队列/主题、分组、并发、重试）；查看异常堆栈
4. 吞吐不足：提高并发、设置 `prefetch-count`、启用批量；必要时提升连接池配置
5. 幂等需求：结合 `businessKey` 与外部存储做去重

---

## 📄 许可证
Apache License 2.0

---

QuickMQ —— 让消息队列使用更简单！🚀
