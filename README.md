# QuickMQ - 统一消息队列接口

[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](https://opensource.org/licenses/Apache-2.0)
[![Java](https://img.shields.io/badge/Java-17+-orange.svg)](https://openjdk.java.net/)
[![Spring Boot](https://img.shields.io/badge/Spring%20Boot-3.2+-green.svg)](https://spring.io/projects/spring-boot)
[![Maven](https://img.shields.io/badge/Maven-3.6+-red.svg)](https://maven.apache.org/)

## 🎯 项目简介

QuickMQ 是一个开源的 Spring Boot Starter 项目，旨在解决企业级应用中消息队列使用复杂、切换困难的问题。它提供统一的消息队列接口，支持多种 MQ 实现，让您使用同样的代码和注解，不管底层使用哪种 MQ 都能开箱即用。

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
│   │       │   ├── KafkaTemplate.java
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
│   │       ├── example/                 # 使用示例
│   │       │   └── QuickMQExample.java
│   │       └── SpringBootStarterQuickmqApplication.java
│   ├── src/main/resources/
│   │   ├── META-INF/
│   │   │   └── spring.factories        # Spring Boot 自动配置
│   │   └── application-quickmq.yml     # 配置示例
│   ├── pom.xml                         # Maven 配置
│   └── README.md                       # 详细文档
└── README.md                           # 项目总览
```

## 🚀 快速开始

### 1. 克隆项目

```bash
git clone https://github.com/your-username/QuickMQ.git
cd QuickMQ
```

### 2. 构建项目

```bash
mvn clean install
```

### 3. 运行示例

```bash
cd spring-boot-starter-quickmq
mvn spring-boot:run
```

### 4. 查看效果

应用启动后会自动演示各种消息发送和接收功能，查看控制台输出和日志了解详情。

## 📖 使用文档

详细的 API 文档和使用说明请查看：
- [QuickMQ Starter 详细文档](./spring-boot-starter-quickmq/README.md)
- [配置说明](./spring-boot-starter-quickmq/src/main/resources/application-quickmq.yml)
- [使用示例](./spring-boot-starter-quickmq/src/main/java/com/wei/springbootstarterquickmq/example/QuickMQExample.java)

## 🔧 技术栈

- **Java 17+** - 基础语言
- **Spring Boot 3.2+** - 应用框架
- **Spring Boot Starter** - 自动配置
- **Maven** - 构建工具
- **Lombok** - 代码简化
- **Jackson** - JSON 处理

## 🎯 支持的 MQ

| MQ 类型 | 状态 | 特性支持 |
|---------|------|----------|
| RabbitMQ | ✅ 完整支持 | 队列、主题、延迟、死信、优先级 |
| Kafka | 🚧 基础支持 | 主题、分区、消费者组 |
| RocketMQ | 🚧 基础支持 | 主题、生产者组、消费者组 |
| ActiveMQ | 🚧 基础支持 | 队列、主题、持久化 |
| Pulsar | 🚧 基础支持 | 主题、租户、命名空间 |

## 🤝 贡献指南

我们欢迎所有形式的贡献！请查看 [CONTRIBUTING.md](CONTRIBUTING.md) 了解如何参与项目开发。

### 贡献方式

1. **报告 Bug** - 在 [Issues](../../issues) 中报告问题
2. **功能建议** - 在 [Discussions](../../discussions) 中讨论新功能
3. **代码贡献** - Fork 项目并提交 Pull Request
4. **文档改进** - 帮助完善文档和示例

### 开发环境

- Java 17+
- Maven 3.6+
- Spring Boot 3.2+
- IDE: IntelliJ IDEA 或 Eclipse

## 📄 许可证

本项目采用 [Apache License 2.0](LICENSE) 许可证。

## 📞 联系我们

- 项目主页：https://github.com/your-username/QuickMQ
- 问题反馈：https://github.com/your-username/QuickMQ/issues
- 功能讨论：https://github.com/your-username/QuickMQ/discussions
- 邮箱：your.email@example.com

## 🙏 致谢

感谢所有为这个项目做出贡献的开发者和用户！

特别感谢：
- Spring Boot 团队提供的优秀框架
- 各种 MQ 项目的开源贡献者
- 所有使用和反馈的用户

## 📈 项目规划

### 短期目标 (1-3个月)
- [x] 完成基础架构设计
- [x] 实现 RabbitMQ 完整支持
- [x] 创建 Spring Boot Starter
- [ ] 完善单元测试
- [ ] 添加集成测试

### 中期目标 (3-6个月)
- [ ] 完善其他 MQ 实现
- [ ] 添加性能监控
- [ ] 支持消息追踪
- [ ] 添加管理控制台

### 长期目标 (6-12个月)
- [ ] 支持云原生部署
- [ ] 添加消息治理功能
- [ ] 支持多语言客户端
- [ ] 建立用户社区

---

**QuickMQ** - 让消息队列使用更简单！ 🚀

如果这个项目对您有帮助，请给我们一个 ⭐ Star！
