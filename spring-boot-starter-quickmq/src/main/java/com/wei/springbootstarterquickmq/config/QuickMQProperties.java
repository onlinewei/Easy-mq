package com.wei.springbootstarterquickmq.config;

import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * QuickMQ配置属性
 * 
 * @author QuickMQ Team
 * @since 1.0.0
 */
@Data
@ConfigurationProperties(prefix = "quickmq")
public class QuickMQProperties {
    
    /**
     * 是否启用QuickMQ
     */
    private boolean enabled = true;
    
    /**
     * MQ类型
     * 支持：rabbitmq, kafka, rocketmq, activemq, pulsar
     */
    private String type = "rabbitmq";
    
    /**
     * 应用名称
     */
    private String applicationName = "quickmq-application";
    
    /**
     * 实例ID
     */
    private String instanceId;
    
    /**
     * 是否启用自动配置
     */
    private boolean autoConfiguration = true;
    
    /**
     * 是否启用健康检查
     */
    private boolean healthCheck = true;
    
    /**
     * 是否启用指标收集
     */
    private boolean metrics = true;
    
    /**
     * 是否启用链路追踪
     */
    private boolean tracing = false;
    
    /**
     * 是否启用消息日志
     */
    private boolean messageLogging = true;
    
    /**
     * 是否启用性能监控
     */
    private boolean performanceMonitoring = false;
    
    /**
     * 连接池配置
     */
    private ConnectionPool connectionPool = new ConnectionPool();
    
    /**
     * 重试配置
     */
    private Retry retry = new Retry();
    
    /**
     * 批量配置
     */
    private Batch batch = new Batch();
    
    /**
     * 安全配置
     */
    private Security security = new Security();
    
    /**
     * 监控配置
     */
    private Monitoring monitoring = new Monitoring();
    
    /**
     * RabbitMQ配置
     */
    private RabbitMQ rabbitmq = new RabbitMQ();
    
    /**
     * Kafka配置
     */
    private Kafka kafka = new Kafka();
    
    /**
     * RocketMQ配置
     */
    private RocketMQ rocketmq = new RocketMQ();
    
    /**
     * ActiveMQ配置
     */
    private ActiveMQ activemq = new ActiveMQ();
    
    /**
     * Pulsar配置
     */
    private Pulsar pulsar = new Pulsar();
    
    /**
     * 连接池配置
     */
    @Data
    public static class ConnectionPool {
        private int minConnections = 2;
        private int maxConnections = 10;
        private long connectionTimeout = 30000L;
        private long idleTimeout = 60000L;
        private long maxLifetime = 300000L;
        private String validationQuery;
        private boolean validationEnabled = true;
    }
    
    /**
     * 重试配置
     */
    @Data
    public static class Retry {
        private int maxAttempts = 3;
        private long initialDelay = 1000L;
        private double multiplier = 2.0;
        private long maxDelay = 60000L;
        private boolean exponentialBackoff = true;
        private String strategy = "EXPONENTIAL";
    }
    
    /**
     * 批量配置
     */
    @Data
    public static class Batch {
        private int size = 100;
        private long timeout = 1000L;
        private boolean enabled = false;
        private String strategy = "SIZE";
    }
    
    /**
     * 安全配置
     */
    @Data
    public static class Security {
        private boolean sslEnabled = false;
        private String sslProtocol = "TLSv1.2";
        private String keyStorePath;
        private String keyStorePassword;
        private String trustStorePath;
        private String trustStorePassword;
        private boolean authenticationEnabled = false;
        private String username;
        private String password;
        private boolean encryptionEnabled = false;
        private String encryptionAlgorithm = "AES";
        private String encryptionKey;
    }
    
    /**
     * 监控配置
     */
    @Data
    public static class Monitoring {
        private boolean jmxEnabled = false;
        private int jmxPort = 9999;
        private boolean webEnabled = false;
        private int webPort = 8080;
        private boolean prometheusEnabled = false;
        private int prometheusPort = 9090;
        private boolean grafanaEnabled = false;
        private int grafanaPort = 3000;
    }
    
    /**
     * RabbitMQ配置
     */
    @Data
    public static class RabbitMQ {
        private String host = "localhost";
        private int port = 5672;
        private String virtualHost = "/";
        private String username = "guest";
        private String password = "guest";
        private long connectionTimeout = 30000L;
        private long channelRpcTimeout = 10000L;
        private boolean publisherConfirms = true;
        private boolean publisherReturns = true;
        private boolean consumerAck = true;
        private int prefetchCount = 1;
        private boolean deadLetterEnabled = false;
        private String deadLetterExchange = "dlx";
        private String deadLetterRoutingKey = "dlq";
        private boolean delayEnabled = false;
        private String delayExchange = "delay";
        private boolean priorityEnabled = false;
        private int maxPriority = 10;
    }
    
    /**
     * Kafka配置
     */
    @Data
    public static class Kafka {
        private String bootstrapServers = "localhost:9092";
        private String clientId;
        private String groupId;
        private boolean enableAutoCommit = false;
        private long autoCommitInterval = 1000L;
        private long sessionTimeout = 30000L;
        private long heartbeatInterval = 3000L;
        private String partitionAssignmentStrategy = "org.apache.kafka.clients.consumer.RangeAssignor";
        private boolean enableIdempotence = true;
        private String acks = "all";
        private int retries = 3;
        private int batchSize = 16384;
        private long bufferMemory = 33554432L;
        private String compressionType = "snappy";
        private boolean enableTransactions = false;
        private long transactionTimeout = 60000L;
    }
    
    /**
     * RocketMQ配置
     */
    @Data
    public static class RocketMQ {
        private String nameServer = "localhost:9876";
        private String producerGroup = "quickmq-producer-group";
        private String consumerGroup = "quickmq-consumer-group";
        private String instanceName;
        private boolean vipChannelEnabled = false;
        private boolean messageTraceEnabled = false;
        private boolean messageTraceStoreEnabled = false;
        private String messageTraceStorePath = "/tmp/rocketmq/trace";
        private boolean messageTraceSamplingEnabled = false;
        private double messageTraceSamplingRate = 0.1;
        private boolean messageTraceAsyncStoreEnabled = true;
        private int messageTraceAsyncStoreThreadNum = 2;
        private boolean messageTraceAsyncStoreQueueEnabled = true;
        private int messageTraceAsyncStoreQueueSize = 10000;
    }
    
    /**
     * ActiveMQ配置
     */
    @Data
    public static class ActiveMQ {
        private String brokerUrl = "tcp://localhost:61616";
        private String username;
        private String password;
        private String clientId;
        private boolean persistent = true;
        private boolean transacted = false;
        private String acknowledgeMode = "AUTO_ACKNOWLEDGE";
        private boolean asyncSend = false;
        private boolean asyncConsume = false;
        private boolean messagePriorityEnabled = false;
        private boolean messageExpirationEnabled = true;
        private long messageExpiration = 0L;
    }
    
    /**
     * Pulsar配置
     */
    @Data
    public static class Pulsar {
        private String serviceUrl = "pulsar://localhost:6650";
        private String adminUrl = "http://localhost:8080";
        private String tenant = "public";
        private String namespace = "default";
        private boolean authenticationEnabled = false;
        private String authenticationPluginClassName;
        private String authenticationParameters;
        private boolean tlsEnabled = false;
        private String tlsTrustCertsFilePath;
        private boolean tlsAllowInsecureConnection = false;
        private boolean tlsHostnameVerificationEnabled = false;
        private boolean keyStoreEnabled = false;
        private String keyStoreType = "JKS";
        private String keyStorePath;
        private String keyStorePassword;
        private boolean trustStoreEnabled = false;
        private String trustStoreType = "JKS";
        private String trustStorePath;
        private String trustStorePassword;
    }
} 