package com.wei.springbootstarterquickmq.listener;

import com.wei.springbootstarterquickmq.annotation.QuickMQListener;
import com.wei.springbootstarterquickmq.config.QuickMQProperties;
import com.wei.springbootstarterquickmq.core.QuickMQTemplate;
import com.wei.springbootstarterquickmq.retry.RetryPolicyImpl;
import com.wei.springbootstarterquickmq.statistics.MQStatisticsImpl;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.core.*;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.listener.SimpleMessageListenerContainer;
import org.springframework.amqp.rabbit.listener.adapter.MessageListenerAdapter;
import org.springframework.amqp.rabbit.retry.RejectAndDontRequeueRecoverer;
import org.springframework.beans.BeansException;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.context.ApplicationContext;
import org.springframework.core.annotation.AnnotationUtils;
import org.springframework.stereotype.Component;
import org.springframework.util.ReflectionUtils;
import org.springframework.util.StringUtils;

import java.lang.reflect.Method;
import java.util.Arrays;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.List;

/**
 * QuickMQ监听器处理器
 * 处理@QuickMQListener注解，创建实际的消息消费容器
 * 
 * @author QuickMQ Team
 * @since 1.0.0
 */
@Slf4j
@Component
public class QuickMQListenerProcessor implements BeanPostProcessor {
    
    private final MessageListenerRegistry registry;
    private final ApplicationContext applicationContext;
    private final ConcurrentHashMap<String, MessageConsumerContainer> containers;
    private final ScheduledExecutorService scheduler;
    
    @Autowired
    private QuickMQProperties quickMQProperties;
    
    @Autowired
    private QuickMQTemplate quickMQTemplate;
    
    public QuickMQListenerProcessor(MessageListenerRegistry registry, ApplicationContext applicationContext) {
        this.registry = registry;
        this.applicationContext = applicationContext;
        this.containers = new ConcurrentHashMap<>();
        this.scheduler = Executors.newScheduledThreadPool(2);
    }
    
    @Override
    public Object postProcessAfterInitialization(Object bean, String beanName) throws BeansException {
        Class<?> beanClass = bean.getClass();
        
        // 处理类级别的注解
        QuickMQListener classAnnotation = AnnotationUtils.findAnnotation(beanClass, QuickMQListener.class);
        if (classAnnotation != null) {
            processClassAnnotation(bean, beanName, classAnnotation);
        }
        
        // 处理方法级别的注解
        Method[] methods = ReflectionUtils.getAllDeclaredMethods(beanClass);
        for (Method method : methods) {
            QuickMQListener methodAnnotation = AnnotationUtils.findAnnotation(method, QuickMQListener.class);
            if (methodAnnotation != null) {
                processMethodAnnotation(bean, beanName, method, methodAnnotation);
            }
        }
        
        return bean;
    }
    
    /**
     * 处理类级别的注解
     */
    private void processClassAnnotation(Object bean, String beanName, QuickMQListener annotation) {
        log.info("处理类级别的@QuickMQListener注解，Bean：{}", beanName);
        
        // 检查Bean是否实现了MessageListener接口
        if (bean instanceof com.wei.springbootstarterquickmq.listener.MessageListener) {
            com.wei.springbootstarterquickmq.listener.MessageListener listener = 
                (com.wei.springbootstarterquickmq.listener.MessageListener) bean;
            
            // 注册监听器
            registry.registerListener(listener, annotation);
            
            // 创建消息消费容器
            createMessageContainer(bean, beanName, annotation, listener);
            
        } else {
            log.warn("Bean {} 没有实现MessageListener接口，无法注册为消息监听器", beanName);
        }
    }
    
    /**
     * 处理方法级别的注解
     */
    private void processMethodAnnotation(Object bean, String beanName, Method method, QuickMQListener annotation) {
        log.info("处理方法级别的@QuickMQListener注解，Bean：{}，方法：{}", beanName, method.getName());
        
        // 创建方法监听器包装器
        MethodMessageListener methodListener = new MethodMessageListener(bean, method, annotation);
        
        // 注册监听器
        registry.registerListener(methodListener, annotation);
        
        // 创建消息消费容器
        createMessageContainer(bean, beanName + "." + method.getName(), annotation, methodListener);
    }
    
    /**
     * 创建消息消费容器
     */
    private void createMessageContainer(Object bean, String containerName, QuickMQListener annotation, 
                                     com.wei.springbootstarterquickmq.listener.MessageListener listener) {
        try {
            // 根据MQ类型创建对应的消费容器
            String mqType = quickMQProperties.getType().toLowerCase();
            
            switch (mqType) {
                case "rabbitmq":
                    createRabbitMQContainer(bean, containerName, annotation, listener);
                    break;
                case "kafka":
                    createKafkaContainer(bean, containerName, annotation, listener);
                    break;
                case "rocketmq":
                    createRocketMQContainer(bean, containerName, annotation, listener);
                    break;
                case "activemq":
                    createActiveMQContainer(bean, containerName, annotation, listener);
                    break;
                case "pulsar":
                    createPulsarContainer(bean, containerName, annotation, listener);
                    break;
                default:
                    log.warn("不支持的MQ类型：{}，跳过容器创建", mqType);
                    return;
            }
            
        } catch (Exception e) {
            log.error("创建消息消费容器失败：{}", containerName, e);
        }
    }
    
    /**
     * 创建RabbitMQ消费容器
     */
    private void createRabbitMQContainer(Object bean, String containerName, QuickMQListener annotation, 
                                       com.wei.springbootstarterquickmq.listener.MessageListener listener) {
        try {
            // 获取连接工厂
            ConnectionFactory connectionFactory = applicationContext.getBean(ConnectionFactory.class);
            if (connectionFactory == null) {
                log.warn("无法获取RabbitMQ连接工厂，跳过容器创建：{}", containerName);
                return;
            }
            
            // 创建消息监听器适配器
            MessageListenerAdapter adapter = new MessageListenerAdapter(bean);
            adapter.setDefaultListenerMethod("onMessage");
            
            // 创建消息消费容器
            SimpleMessageListenerContainer container = new SimpleMessageListenerContainer(connectionFactory);
            container.setMessageListener(adapter);
            
            // 配置容器属性
            configureRabbitMQContainer(container, annotation);
            
            // 设置队列
            String[] queues = annotation.queues();
            if (queues.length > 0) {
                container.setQueueNames(queues);
            } else {
                container.setQueueNames("default.queue");
            }
            
            // 设置主题（如果指定了主题）
            String[] topics = annotation.topics();
            if (topics.length > 0) {
                setupTopicQueues(topics, annotation, container);
            }
            
            // 启动容器
            if (annotation.autoStartup()) {
                container.start();
                log.info("RabbitMQ消息消费容器启动成功：{}", containerName);
            }
            
            // 保存容器引用
            MessageConsumerContainer consumerContainer = new MessageConsumerContainer(
                containerName, "rabbitmq", container, listener, annotation);
            containers.put(containerName, consumerContainer);
            
        } catch (Exception e) {
            log.error("创建RabbitMQ消费容器失败：{}", containerName, e);
        }
    }
    
    /**
     * 创建Kafka消费容器
     */
    private void createKafkaContainer(Object bean, String containerName, QuickMQListener annotation, 
                                    com.wei.springbootstarterquickmq.listener.MessageListener listener) {
        try {
            log.info("创建Kafka消费容器：{}", containerName);
            
            // 获取Kafka配置
            QuickMQProperties.Kafka kafkaConfig = quickMQProperties.getKafka();
            if (kafkaConfig == null) {
                log.warn("Kafka配置未找到，跳过容器创建：{}", containerName);
                return;
            }
            
            // 创建Kafka消费容器
            KafkaConsumerContainer kafkaContainer = new KafkaConsumerContainer(
                containerName, annotation, listener, kafkaConfig);
            
            // 启动容器
            if (annotation.autoStartup()) {
                kafkaContainer.start();
                log.info("Kafka消费容器启动成功：{}", containerName);
            }
            
            // 保存容器引用
            MessageConsumerContainer consumerContainer = new MessageConsumerContainer(
                containerName, "kafka", kafkaContainer, listener, annotation);
            containers.put(containerName, consumerContainer);
            
        } catch (Exception e) {
            log.error("创建Kafka消费容器失败：{}", containerName, e);
        }
    }
    
    /**
     * 创建RocketMQ消费容器
     */
    private void createRocketMQContainer(Object bean, String containerName, QuickMQListener annotation, 
                                       com.wei.springbootstarterquickmq.listener.MessageListener listener) {
        try {
            log.info("创建RocketMQ消费容器：{}", containerName);
            
            // 获取RocketMQ配置
            QuickMQProperties.RocketMQ rocketMQConfig = quickMQProperties.getRocketmq();
            if (rocketMQConfig == null) {
                log.warn("RocketMQ配置未找到，跳过容器创建：{}", containerName);
                return;
            }
            
            // 创建RocketMQ消费容器
            RocketMQConsumerContainer rocketMQContainer = new RocketMQConsumerContainer(
                containerName, annotation, listener, rocketMQConfig);
            
            // 启动容器
            if (annotation.autoStartup()) {
                rocketMQContainer.start();
                log.info("RocketMQ消费容器启动成功：{}", containerName);
            }
            
            // 保存容器引用
            MessageConsumerContainer consumerContainer = new MessageConsumerContainer(
                containerName, "rocketmq", rocketMQContainer, listener, annotation);
            containers.put(containerName, consumerContainer);
            
        } catch (Exception e) {
            log.error("创建RocketMQ消费容器失败：{}", containerName, e);
        }
    }
    
    /**
     * 创建ActiveMQ消费容器
     */
    private void createActiveMQContainer(Object bean, String containerName, QuickMQListener annotation, 
                                       com.wei.springbootstarterquickmq.listener.MessageListener listener) {
        try {
            log.info("创建ActiveMQ消费容器：{}", containerName);
            
            // 获取ActiveMQ配置
            QuickMQProperties.ActiveMQ activeMQConfig = quickMQProperties.getActivemq();
            if (activeMQConfig == null) {
                log.warn("ActiveMQ配置未找到，跳过容器创建：{}", containerName);
                return;
            }
            
            // 创建ActiveMQ消费容器
            ActiveMQConsumerContainer activeMQContainer = new ActiveMQConsumerContainer(
                containerName, annotation, listener, activeMQConfig);
            
            // 启动容器
            if (annotation.autoStartup()) {
                activeMQContainer.start();
                log.info("ActiveMQ消费容器启动成功：{}", containerName);
            }
            
            // 保存容器引用
            MessageConsumerContainer consumerContainer = new MessageConsumerContainer(
                containerName, "activemq", activeMQContainer, listener, annotation);
            containers.put(containerName, consumerContainer);
            
        } catch (Exception e) {
            log.error("创建ActiveMQ消费容器失败：{}", containerName, e);
        }
    }
    
    /**
     * 创建Pulsar消费容器
     */
    private void createPulsarContainer(Object bean, String containerName, QuickMQListener annotation, 
                                     com.wei.springbootstarterquickmq.listener.MessageListener listener) {
        try {
            log.info("创建Pulsar消费容器：{}", containerName);
            
            // 获取Pulsar配置
            QuickMQProperties.Pulsar pulsarConfig = quickMQProperties.getPulsar();
            if (pulsarConfig == null) {
                log.warn("Pulsar配置未找到，跳过容器创建：{}", containerName);
                return;
            }
            
            // 创建Pulsar消费容器
            PulsarConsumerContainer pulsarContainer = new PulsarConsumerContainer(
                containerName, annotation, listener, pulsarConfig);
            
            // 启动容器
            if (annotation.autoStartup()) {
                pulsarContainer.start();
                log.info("Pulsar消费容器启动成功：{}", containerName);
            }
            
            // 保存容器引用
            MessageConsumerContainer consumerContainer = new MessageConsumerContainer(
                containerName, "pulsar", pulsarContainer, listener, annotation);
            containers.put(containerName, consumerContainer);
            
        } catch (Exception e) {
            log.error("创建Pulsar消费容器失败：{}", containerName, e);
        }
    }
    
    /**
     * 配置RabbitMQ容器
     */
    private void configureRabbitMQContainer(SimpleMessageListenerContainer container, QuickMQListener annotation) {
        // 并发配置
        container.setConcurrentConsumers(annotation.concurrency());
        container.setMaxConcurrentConsumers(annotation.maxConcurrency());
        
        // 预取配置
        container.setPrefetchCount(annotation.prefetchCount());
        
        // 确认模式
        if (!annotation.autoAck()) {
            container.setAcknowledgeMode(org.springframework.amqp.core.AcknowledgeMode.MANUAL);
        }
        
        // 是否独占
        container.setExclusive(annotation.exclusive());
        
        // 消费者标签
        if (StringUtils.hasText(annotation.consumerTag())) {
            container.setConsumerTagStrategy(queue -> annotation.consumerTag());
        }
        
        // 批量消费
        if (annotation.batchSize() > 1) {
            container.setBatchSize(annotation.batchSize());
            container.setConsumerBatchEnabled(true);
        }
        
        // 重试配置
        if (annotation.maxRetries() > 0) {
            configureRetryAdvice(container, annotation);
        }
    }
    
    /**
     * 配置重试建议链
     */
    private void configureRetryAdvice(SimpleMessageListenerContainer container, QuickMQListener annotation) {
        try {
            // 创建重试策略
            RetryPolicyImpl retryPolicy = RetryPolicyImpl.exponentialBackoff(
                annotation.maxRetries(),
                annotation.retryDelay(),
                annotation.retryMultiplier(),
                annotation.maxRetryDelay()
            );
            
            // 创建重试拦截器 - 使用Spring AOP的Advice
            org.aopalliance.aop.Advice retryAdvice = org.springframework.retry.interceptor.RetryInterceptorBuilder.stateless()
                .maxAttempts(annotation.maxRetries())
                .backOffOptions(annotation.retryDelay(), annotation.retryMultiplier(), annotation.maxRetryDelay())
                .build();
            
            container.setAdviceChain(retryAdvice);
            
            log.debug("配置重试策略：{}", retryPolicy.getDescription());
            
        } catch (Exception e) {
            log.warn("配置重试建议链失败", e);
        }
    }
    
    /**
     * 设置主题队列
     */
    private void setupTopicQueues(String[] topics, QuickMQListener annotation, SimpleMessageListenerContainer container) {
        try {
            // 这里需要根据具体的MQ实现来创建队列和绑定
            // 暂时使用默认队列，实际实现中需要调用对应的MQ管理接口
            
            String[] queues = new String[topics.length];
            for (int i = 0; i < topics.length; i++) {
                String topic = topics[i];
                String queueName = topic + ".queue." + annotation.group();
                queues[i] = queueName;
                
                // 创建队列和绑定（这里需要根据MQ类型调用不同的实现）
                createTopicQueueAndBinding(topic, queueName, annotation);
            }
            
            container.setQueueNames(queues);
            
        } catch (Exception e) {
            log.error("设置主题队列失败", e);
        }
    }
    
    /**
     * 创建主题队列和绑定
     */
    private void createTopicQueueAndBinding(String topic, String queueName, QuickMQListener annotation) {
        try {
            // 这里需要根据当前使用的MQ类型来创建队列和绑定
            // 暂时记录日志，实际实现中需要调用对应的MQ管理接口
            
            log.info("创建主题队列：{}，绑定到主题：{}", queueName, topic);
            
            // TODO: 根据MQ类型调用对应的管理接口
            // 例如：RabbitMQ需要创建队列、交换机和绑定
            // Kafka需要创建消费者组和分区分配
            // RocketMQ需要创建消费者组和订阅关系
            
        } catch (Exception e) {
            log.error("创建主题队列和绑定失败：{} -> {}", topic, queueName, e);
        }
    }
    
    /**
     * 方法消息监听器包装器
     */
    private static class MethodMessageListener implements com.wei.springbootstarterquickmq.listener.MessageListener {
        
        private final Object bean;
        private final Method method;
        private final QuickMQListener annotation;
        
        public MethodMessageListener(Object bean, Method method, QuickMQListener annotation) {
            this.bean = bean;
            this.method = method;
            this.annotation = annotation;
            
            // 设置方法可访问
            ReflectionUtils.makeAccessible(method);
        }
        
        @Override
        public MessageProcessResult onMessage(com.wei.springbootstarterquickmq.model.Message message) {
            try {
                // 调用方法
                Object result = method.invoke(bean, message);
                
                if (result instanceof MessageProcessResult) {
                    return (MessageProcessResult) result;
                } else {
                    // 如果方法返回的不是MessageProcessResult，创建一个成功的结果
                    return MessageProcessResult.success(message.getMessageId(), result);
                }
                
            } catch (Exception e) {
                log.error("方法消息处理失败，Bean：{}，方法：{}，消息ID：{}", 
                    bean.getClass().getSimpleName(), method.getName(), message.getMessageId(), e);
                
                return MessageProcessResult.failure(message.getMessageId(), e.getMessage());
            }
        }
        
        @Override
        public String getListenerName() {
            return bean.getClass().getSimpleName() + "." + method.getName();
        }
        
        @Override
        public int getPriority() {
            return annotation.priority();
        }
        
        @Override
        public boolean supportsMessageType(String messageType) {
            String[] messageTypes = annotation.messageTypes();
            return messageTypes.length == 0 || Arrays.asList(messageTypes).contains(messageType);
        }
        
        @Override
        public boolean supportsQueue(String queue) {
            String[] queues = annotation.queues();
            return queues.length == 0 || Arrays.asList(queues).contains(queue);
        }
        
        @Override
        public boolean supportsTopic(String topic) {
            String[] topics = annotation.topics();
            return topics.length == 0 || Arrays.asList(topics).contains(topic);
        }
    }
    
    /**
     * 消息消费容器包装类
     */
    private static class MessageConsumerContainer {
        private final String containerName;
        private final String mqType;
        private final Object container;
        private final com.wei.springbootstarterquickmq.listener.MessageListener listener;
        private final QuickMQListener annotation;
        private boolean running = false;
        
        public MessageConsumerContainer(String containerName, String mqType, Object container, 
                                     com.wei.springbootstarterquickmq.listener.MessageListener listener, 
                                     QuickMQListener annotation) {
            this.containerName = containerName;
            this.mqType = mqType;
            this.container = container;
            this.listener = listener;
            this.annotation = annotation;
        }
        
        public void start() {
            if (container instanceof SimpleMessageListenerContainer) {
                ((SimpleMessageListenerContainer) container).start();
                running = true;
                log.info("容器启动成功：{}", containerName);
            } else if (container instanceof AbstractConsumerContainer) {
                ((AbstractConsumerContainer) container).start();
                running = true;
                log.info("容器启动成功：{}", containerName);
            } else {
                log.warn("容器类型不支持启动：{}，类型：{}", containerName, mqType);
            }
        }
        
        public void stop() {
            if (container instanceof SimpleMessageListenerContainer) {
                ((SimpleMessageListenerContainer) container).stop();
                running = false;
                log.info("容器停止成功：{}", containerName);
            } else if (container instanceof AbstractConsumerContainer) {
                ((AbstractConsumerContainer) container).stop();
                running = false;
                log.info("容器停止成功：{}", containerName);
            } else {
                log.warn("容器类型不支持停止：{}，类型：{}", containerName, mqType);
            }
        }
        
        public boolean isRunning() {
            if (container instanceof SimpleMessageListenerContainer) {
                return ((SimpleMessageListenerContainer) container).isRunning();
            } else if (container instanceof AbstractConsumerContainer) {
                return ((AbstractConsumerContainer) container).isRunning();
            }
            return running;
        }
        
        // Getters
        public String getContainerName() { return containerName; }
        public String getMqType() { return mqType; }
        public Object getContainer() { return container; }
        public com.wei.springbootstarterquickmq.listener.MessageListener getListener() { return listener; }
        public QuickMQListener getAnnotation() { return annotation; }
    }
    
    /**
     * 抽象消费者容器基类
     */
    private abstract static class AbstractConsumerContainer {
        protected final String containerName;
        protected final QuickMQListener annotation;
        protected final com.wei.springbootstarterquickmq.listener.MessageListener listener;
        protected volatile boolean running = false;
        
        public AbstractConsumerContainer(String containerName, QuickMQListener annotation, 
                                      com.wei.springbootstarterquickmq.listener.MessageListener listener) {
            this.containerName = containerName;
            this.annotation = annotation;
            this.listener = listener;
        }
        
        public abstract void start();
        public abstract void stop();
        public abstract boolean isRunning();
        
        protected void setRunning(boolean running) {
            this.running = running;
        }
    }
    
    /**
     * Kafka消费者容器实现
     */
    private static class KafkaConsumerContainer extends AbstractConsumerContainer {
        
        private final QuickMQProperties.Kafka config;
        private org.apache.kafka.clients.consumer.KafkaConsumer<String, String> consumer;
        private final Thread consumerThread;
        private volatile boolean running = false;
        
        public KafkaConsumerContainer(String containerName, QuickMQListener annotation, 
                                   com.wei.springbootstarterquickmq.listener.MessageListener listener,
                                   QuickMQProperties.Kafka config) {
            super(containerName, annotation, listener);
            this.config = config;
            this.consumerThread = new Thread(this::consumeMessages, "kafka-consumer-" + containerName);
        }
        
        @Override
        public void start() {
            try {
                log.info("启动Kafka消费者容器：{}", containerName);
                
                // 创建Kafka消费者
                java.util.Properties props = new java.util.Properties();
                props.put("bootstrap.servers", config.getBootstrapServers());
                props.put("group.id", annotation.group());
                props.put("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
                props.put("value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
                // 替换为实际存在的配置方法（假设Kafka配置类中对应属性名为autoOffsetReset，且存在getter）
                props.put("auto.offset.reset", config.getAutoOffsetReset());
                props.put("enable.auto.commit", config.isEnableAutoCommit());
                props.put("auto.commit.interval.ms", config.getAutoCommitIntervalMs());
                props.put("session.timeout.ms", config.getSessionTimeoutMs());
                props.put("max.poll.records", config.getMaxPollRecords());
                props.put("max.poll.interval.ms", config.getMaxPollIntervalMs());
                
                this.consumer = new org.apache.kafka.clients.consumer.KafkaConsumer<>(props);
                
                // 订阅主题
                String[] topics = annotation.topics();
                if (topics.length > 0) {
                    consumer.subscribe(java.util.Arrays.asList(topics));
                } else {
                    String[] queues = annotation.queues();
                    if (queues.length > 0) {
                        consumer.subscribe(java.util.Arrays.asList(queues));
                    } else {
                        consumer.subscribe(java.util.Arrays.asList("default-topic"));
                    }
                }
                
                // 启动消费线程
                running = true;
                consumerThread.start();
                
                setRunning(true);
                log.info("Kafka消费者容器启动成功：{}", containerName);
                
            } catch (Exception e) {
                log.error("启动Kafka消费者容器失败：{}", containerName, e);
                setRunning(false);
            }
        }
        
        @Override
        public void stop() {
            try {
                log.info("停止Kafka消费者容器：{}", containerName);
                running = false;
                
                if (consumerThread.isAlive()) {
                    consumerThread.interrupt();
                    consumerThread.join(5000);
                }
                
                if (consumer != null) {
                    consumer.close();
                }
                
                setRunning(false);
                log.info("Kafka消费者容器停止成功：{}", containerName);
                
            } catch (Exception e) {
                log.error("停止Kafka消费者容器失败：{}", containerName, e);
            }
        }
        
        @Override
        public boolean isRunning() {
            return running && consumerThread.isAlive();
        }
        
        private void consumeMessages() {
            try {
                while (running && !Thread.currentThread().isInterrupted()) {
                    try {
                        org.apache.kafka.clients.consumer.ConsumerRecords<String, String> records = 
                            consumer.poll(java.time.Duration.ofMillis(config.getPollTimeoutMs()));
                        
                        for (org.apache.kafka.clients.consumer.ConsumerRecord<String, String> record : records) {
                            try {
                                // 创建消息对象
                                com.wei.springbootstarterquickmq.model.Message message = 
                                    new com.wei.springbootstarterquickmq.model.Message();
                                message.setMessageId(record.key() != null ? record.key() : record.topic() + "-" + record.offset());
                                message.setPayload(record.value());
                                message.setTopic(record.topic());
                                message.setQueue(record.topic());
                                message.setMessageType("kafka");
                                
                                // 处理消息
                                com.wei.springbootstarterquickmq.listener.MessageProcessResult result = 
                                    listener.onMessage(message);
                                
                                if (result.getSuccess()) {
                                    log.debug("Kafka消息处理成功：{}", message.getMessageId());
                                } else {
                                    log.warn("Kafka消息处理失败：{}，原因：{}", message.getMessageId(), result.getErrorDetail());
                                }
                                
                            } catch (Exception e) {
                                log.error("处理Kafka消息失败：{}", record.topic() + "-" + record.offset(), e);
                            }
                        }
                        
                        // 手动提交偏移量
                        if (!config.isEnableAutoCommit()) {
                            consumer.commitSync();
                        }
                        
                    } catch (Exception e) {
                        log.error("Kafka消息轮询失败", e);
                        Thread.sleep(1000);
                    }
                }
            } catch (InterruptedException e) {
                log.info("Kafka消费者线程被中断：{}", containerName);
                Thread.currentThread().interrupt();
            } catch (Exception e) {
                log.error("Kafka消费者线程异常：{}", containerName, e);
            }
        }
    }
    
    /**
     * RocketMQ消费者容器实现
     */
    private static class RocketMQConsumerContainer extends AbstractConsumerContainer {
        
        private final QuickMQProperties.RocketMQ config;
        private org.apache.rocketmq.client.consumer.DefaultMQPushConsumer consumer;
        
        public RocketMQConsumerContainer(String containerName, QuickMQListener annotation, 
                                      com.wei.springbootstarterquickmq.listener.MessageListener listener,
                                      QuickMQProperties.RocketMQ config) {
            super(containerName, annotation, listener);
            this.config = config;
        }
        
        @Override
        public void start() {
            try {
                log.info("启动RocketMQ消费者容器：{}", containerName);
                
                // 创建RocketMQ消费者
                consumer = new org.apache.rocketmq.client.consumer.DefaultMQPushConsumer(annotation.group());
                consumer.setNamesrvAddr(config.getNameServer());
                consumer.setInstanceName(config.getConsumerInstanceName());
                consumer.setConsumeFromWhere(org.apache.rocketmq.common.consumer.ConsumeFromWhere.CONSUME_FROM_LAST_OFFSET);
                consumer.setConsumeTimeout(config.getConsumeTimeout());
                consumer.setPullBatchSize(config.getPullBatchSize());
                consumer.setPullInterval(config.getPullInterval());
                consumer.setMaxReconsumeTimes(config.getMaxReconsumeTimes());
                consumer.setSuspendCurrentQueueTimeMillis(config.getSuspendCurrentQueueTimeMillis());
                
                // 设置消息监听器
                consumer.registerMessageListener(new org.apache.rocketmq.client.consumer.listener.MessageListenerConcurrently() {
                    @Override
                    public org.apache.rocketmq.client.consumer.listener.ConsumeConcurrentlyStatus consumeMessage(
                            List<org.apache.rocketmq.common.message.MessageExt> msgs,
                            org.apache.rocketmq.client.consumer.listener.ConsumeConcurrentlyContext context) {
                        
                        for (org.apache.rocketmq.common.message.MessageExt msg : msgs) {
                            try {
                                // 创建消息对象
                                com.wei.springbootstarterquickmq.model.Message message = 
                                    new com.wei.springbootstarterquickmq.model.Message();
                                message.setMessageId(msg.getKeys() != null ? msg.getKeys() : msg.getMsgId());
                                message.setPayload(new String(msg.getBody(), java.nio.charset.StandardCharsets.UTF_8));
                                message.setTopic(msg.getTopic());
                                message.setQueue(msg.getTopic());
                                message.setMessageType(msg.getTags());
                                
                                // 处理消息
                                com.wei.springbootstarterquickmq.listener.MessageProcessResult result = 
                                    listener.onMessage(message);
                                
                                if (result.getSuccess()) {
                                    log.debug("RocketMQ消息处理成功：{}", message.getMessageId());
                                } else {
                                    log.warn("RocketMQ消息处理失败：{}，原因：{}", message.getMessageId(), result.getErrorDetail());
                                }
                                
                            } catch (Exception e) {
                                log.error("处理RocketMQ消息失败：{}", msg.getMsgId(), e);
                                return org.apache.rocketmq.client.consumer.listener.ConsumeConcurrentlyStatus.RECONSUME_LATER;
                            }
                        }
                        
                        return org.apache.rocketmq.client.consumer.listener.ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
                    }
                });
                
                // 订阅主题
                String[] topics = annotation.topics();
                if (topics.length > 0) {
                    for (String topic : topics) {
                        consumer.subscribe(topic, "*");
                    }
                } else {
                    String[] queues = annotation.queues();
                    if (queues.length > 0) {
                        for (String queue : queues) {
                            consumer.subscribe(queue, "*");
                        }
                    } else {
                        consumer.subscribe("default-topic", "*");
                    }
                }
                
                // 启动消费者
                consumer.start();
                setRunning(true);
                log.info("RocketMQ消费者容器启动成功：{}", containerName);
                
            } catch (Exception e) {
                log.error("启动RocketMQ消费者容器失败：{}", containerName, e);
                setRunning(false);
            }
        }
        
        @Override
        public void stop() {
            try {
                log.info("停止RocketMQ消费者容器：{}", containerName);
                
                if (consumer != null) {
                    consumer.shutdown();
                }
                
                setRunning(false);
                log.info("RocketMQ消费者容器停止成功：{}", containerName);
                
            } catch (Exception e) {
                log.error("停止RocketMQ消费者容器失败：{}", containerName, e);
            }
        }
        
        @Override
        public boolean isRunning() {
            // 使用更安全的方法检查消费者状态
            try {
                return consumer != null && consumer.getDefaultMQPushConsumerImpl() != null && 
                       "RUNNING".equals(consumer.getDefaultMQPushConsumerImpl().getServiceState().name());
            } catch (Exception e) {
                log.debug("检查RocketMQ消费者状态时发生异常", e);
                return false;
            }
        }
    }
    
    /**
     * ActiveMQ消费者容器实现
     */
    private static class ActiveMQConsumerContainer extends AbstractConsumerContainer {
        
        private final QuickMQProperties.ActiveMQ config;
        private jakarta.jms.Connection connection;
        private jakarta.jms.Session session;
        private jakarta.jms.MessageConsumer consumer;
        
        public ActiveMQConsumerContainer(String containerName, QuickMQListener annotation, 
                                      com.wei.springbootstarterquickmq.listener.MessageListener listener,
                                      QuickMQProperties.ActiveMQ config) {
            super(containerName, annotation, listener);
            this.config = config;
        }
        
        @Override
        public void start() {
            try {
                log.info("启动ActiveMQ消费者容器：{}", containerName);
                
                // 创建连接工厂
                org.apache.activemq.ActiveMQConnectionFactory connectionFactory = 
                    new org.apache.activemq.ActiveMQConnectionFactory(config.getBrokerUrl());
                connectionFactory.setUserName(config.getUsername());
                connectionFactory.setPassword(config.getPassword());
                connectionFactory.setClientID(config.getClientId());
                
                // 创建连接
                connection = connectionFactory.createConnection();
                connection.start();
                
                // 创建会话
                session = connection.createSession(false, jakarta.jms.Session.AUTO_ACKNOWLEDGE);
                
                // 创建目标
                jakarta.jms.Destination destination;
                String[] topics = annotation.topics();
                if (topics.length > 0) {
                    destination = session.createTopic(topics[0]);
                } else {
                    String[] queues = annotation.queues();
                    if (queues.length > 0) {
                        destination = session.createQueue(queues[0]);
                    } else {
                        destination = session.createQueue("default-queue");
                    }
                }
                
                // 创建消费者
                consumer = session.createConsumer(destination);
                
                // 设置消息监听器
                consumer.setMessageListener(new jakarta.jms.MessageListener() {
                    @Override
                    public void onMessage(jakarta.jms.Message jmsMessage) {
                        try {
                            if (jmsMessage instanceof jakarta.jms.TextMessage) {
                                jakarta.jms.TextMessage textMessage = (jakarta.jms.TextMessage) jmsMessage;
                                
                                // 创建消息对象
                                com.wei.springbootstarterquickmq.model.Message message = 
                                    new com.wei.springbootstarterquickmq.model.Message();
                                message.setMessageId(jmsMessage.getJMSCorrelationID() != null ? 
                                    jmsMessage.getJMSCorrelationID() : java.util.UUID.randomUUID().toString());
                                message.setPayload(textMessage.getText());
                                message.setTopic(jmsMessage.getJMSDestination().toString());
                                message.setQueue(jmsMessage.getJMSDestination().toString());
                                message.setMessageType(jmsMessage.getJMSType());
                                
                                // 处理消息
                                com.wei.springbootstarterquickmq.listener.MessageProcessResult result = 
                                    listener.onMessage(message);
                                
                                if (result.getSuccess()) {
                                    log.debug("ActiveMQ消息处理成功：{}", message.getMessageId());
                                } else {
                                    log.warn("ActiveMQ消息处理失败：{}，原因：{}", message.getMessageId(), result.getErrorDetail());
                                }
                                
                            }
                        } catch (Exception e) {
                            log.error("处理ActiveMQ消息失败", e);
                        }
                    }
                });
                
                setRunning(true);
                log.info("ActiveMQ消费者容器启动成功：{}", containerName);
                
            } catch (Exception e) {
                log.error("启动ActiveMQ消费者容器失败：{}", containerName, e);
                setRunning(false);
            }
        }
        
        @Override
        public void stop() {
            try {
                log.info("停止ActiveMQ消费者容器：{}", containerName);
                
                if (consumer != null) {
                    consumer.close();
                }
                if (session != null) {
                    session.close();
                }
                if (connection != null) {
                    connection.close();
                }
                
                setRunning(false);
                log.info("ActiveMQ消费者容器停止成功：{}", containerName);
                
            } catch (Exception e) {
                log.error("停止ActiveMQ消费者容器失败：{}", containerName, e);
            }
        }
        
        @Override
        public boolean isRunning() {
            return connection != null && consumer != null;
        }
    }
    
    /**
     * Pulsar消费者容器实现
     */
    private static class PulsarConsumerContainer extends AbstractConsumerContainer {
        
        private final QuickMQProperties.Pulsar config;
        private org.apache.pulsar.client.api.Consumer<byte[]> consumer;
        
        public PulsarConsumerContainer(String containerName, QuickMQListener annotation, 
                                    com.wei.springbootstarterquickmq.listener.MessageListener listener,
                                    QuickMQProperties.Pulsar config) {
            super(containerName, annotation, listener);
            this.config = config;
        }
        
        @Override
        public void start() {
            try {
                log.info("启动Pulsar消费者容器：{}", containerName);
                
                // 创建Pulsar客户端
                org.apache.pulsar.client.api.ClientBuilder clientBuilder = 
                    org.apache.pulsar.client.api.PulsarClient.builder()
                        .serviceUrl(config.getServiceUrl())
                        .connectionTimeout((int) config.getConnectionTimeoutMs(), java.util.concurrent.TimeUnit.MILLISECONDS)
                        .operationTimeout((int) config.getOperationTimeoutMs(), java.util.concurrent.TimeUnit.MILLISECONDS);
                
                org.apache.pulsar.client.api.PulsarClient pulsarClient = clientBuilder.build();
                
                // 创建消费者
                org.apache.pulsar.client.api.ConsumerBuilder<byte[]> consumerBuilder = 
                    pulsarClient.newConsumer()
                        .subscriptionName(annotation.group())
                        .subscriptionType(org.apache.pulsar.client.api.SubscriptionType.Exclusive)
                        .receiverQueueSize(config.getReceiverQueueSize())
                .ackTimeout((int) config.getAckTimeoutMs(), java.util.concurrent.TimeUnit.MILLISECONDS)
                        .enableRetry(config.isEnableRetry())
                        .deadLetterPolicy(org.apache.pulsar.client.api.DeadLetterPolicy.builder()
                            .maxRedeliverCount(config.getMaxRedeliverCount())
                            .deadLetterTopic(config.getDeadLetterTopic())
                            .build());
                
                // 订阅主题
                String[] topics = annotation.topics();
                if (topics.length > 0) {
                    consumerBuilder.topic(topics);
                } else {
                    String[] queues = annotation.queues();
                    if (queues.length > 0) {
                        consumerBuilder.topic(queues);
                    } else {
                        consumerBuilder.topic("default-topic");
                    }
                }
                
                // 设置消息监听器
                consumerBuilder.messageListener(new org.apache.pulsar.client.api.MessageListener<byte[]>() {
                    @Override
                    public void received(org.apache.pulsar.client.api.Consumer<byte[]> consumer, 
                                       org.apache.pulsar.client.api.Message<byte[]> pulsarMessage) {
                        try {
                            // 创建消息对象
                            com.wei.springbootstarterquickmq.model.Message message = 
                                new com.wei.springbootstarterquickmq.model.Message();
                            message.setMessageId(pulsarMessage.getKey() != null ? 
                                pulsarMessage.getKey() : pulsarMessage.getMessageId().toString());
                            message.setPayload(new String(pulsarMessage.getValue(), java.nio.charset.StandardCharsets.UTF_8));
                            message.setTopic(pulsarMessage.getTopicName());
                            message.setQueue(pulsarMessage.getTopicName());
                            message.setMessageType("pulsar");
                            
                            // 处理消息
                            com.wei.springbootstarterquickmq.listener.MessageProcessResult result = 
                                listener.onMessage(message);
                            
                            if (result.getSuccess()) {
                                log.debug("Pulsar消息处理成功：{}", message.getMessageId());
                                consumer.acknowledge(pulsarMessage);
                            } else {
                                log.warn("Pulsar消息处理失败：{}，原因：{}", message.getMessageId(), result.getErrorDetail());
                                consumer.negativeAcknowledge(pulsarMessage);
                            }
                            
                        } catch (Exception e) {
                            log.error("处理Pulsar消息失败：{}", pulsarMessage.getMessageId(), e);
                            consumer.negativeAcknowledge(pulsarMessage);
                        }
                    }
                });
                
                // 创建并启动消费者
                consumer = consumerBuilder.subscribe();
                setRunning(true);
                log.info("Pulsar消费者容器启动成功：{}", containerName);
                
            } catch (Exception e) {
                log.error("启动Pulsar消费者容器失败：{}", containerName, e);
                setRunning(false);
            }
        }
        
        @Override
        public void stop() {
            try {
                log.info("停止Pulsar消费者容器：{}", containerName);
                
                if (consumer != null) {
                    consumer.close();
                }
                
                setRunning(false);
                log.info("Pulsar消费者容器停止成功：{}", containerName);
                
            } catch (Exception e) {
                log.error("停止Pulsar消费者容器失败：{}", containerName, e);
            }
        }
        
        @Override
        public boolean isRunning() {
            return consumer != null;
        }
    }
    
    /**
     * 获取所有容器
     */
    public ConcurrentHashMap<String, MessageConsumerContainer> getContainers() {
        return containers;
    }
    
    /**
     * 启动所有容器
     */
    public void startAllContainers() {
        containers.values().forEach(container -> {
            if (!container.isRunning()) {
                container.start();
            }
        });
        log.info("所有消息消费容器已启动");
    }
    
    /**
     * 停止所有容器
     */
    public void stopAllContainers() {
        containers.values().forEach(container -> {
            if (container.isRunning()) {
                container.stop();
            }
        });
        log.info("所有消息消费容器已停止");
    }
    
    /**
     * 重启容器
     */
    public void restartContainer(String containerName) {
        MessageConsumerContainer container = containers.get(containerName);
        if (container != null) {
            container.stop();
            container.start();
            log.info("容器重启成功：{}", containerName);
        } else {
            log.warn("容器不存在：{}", containerName);
        }
    }
    
    /**
     * 获取容器状态
     */
    public String getContainerStatus(String containerName) {
        MessageConsumerContainer container = containers.get(containerName);
        if (container != null) {
            return container.isRunning() ? "RUNNING" : "STOPPED";
        }
        return "NOT_FOUND";
    }
    
    /**
     * 关闭资源
     */
    public void close() {
        try {
            stopAllContainers();
            if (scheduler != null) {
                scheduler.shutdown();
                if (!scheduler.awaitTermination(5, TimeUnit.SECONDS)) {
                    scheduler.shutdownNow();
                }
            }
            log.info("QuickMQ监听器处理器资源已关闭");
        } catch (Exception e) {
            log.error("关闭QuickMQ监听器处理器资源失败", e);
        }
    }
}