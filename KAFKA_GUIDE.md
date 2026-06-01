# Kafka 完整 Demo 使用指南

## 项目结构

```
src/main/java/com/example/smallservertest/
├── config/
│   ├── KafkaTopicConfig.java       # Topic 配置
│   ├── KafkaProducerService.java   # 生产者服务
│   └── KafkaConsumerConfig.java    # 消费者配置
├── consumer/
│   ├── OrderConsumer.java          # 订单消费者（多种消费方式）
│   ├── UserConsumer.java           # 用户消费者（多消费者组）
│   ├── SimpleConsumer.java         # 简单消息消费者
│   └── DlqConsumer.java            # 死信队列消费者
├── controller/
│   └── KafkaController.java        # REST API 接口
├── model/
│   ├── OrderMessage.java           # 订单消息实体
│   ├── UserMessage.java            # 用户消息实体
│   └── Result.java                 # 统一响应
└── service/
    └── MessageService.java          # 消息发送服务
```

## 快速启动

### 1. 启动 Kafka（使用 Docker）

```bash
# 启动 Kafka + Zookeeper + Kafka UI
docker-compose up -d

# 查看状态
docker-compose ps

# Kafka Broker: localhost:9092
# Kafka UI: http://localhost:9000
```

### 2. 启动 Spring Boot 应用

```bash
./mvnw spring-boot:run
```

## API 接口测试

### 发送简单字符串消息
```bash
# 发送消息
curl "http://localhost:8080/kafka/simple?message=hello-kafka"

# 发送带 Key 的消息（Key 决定分区）
curl "http://localhost:8080/kafka/simple/key?key=user-1&message=hello"
```

### 发送订单消息（JSON 对象）
```bash
# 发送订单
curl -X POST http://localhost:8080/kafka/order \
  -H "Content-Type: application/json" \
  -d '{
    "productId": "product-001",
    "userId": "user-001",
    "quantity": 2,
    "amount": 199.9
  }'

# 同步发送（阻塞等待确认）
curl -X POST http://localhost:8080/kafka/order/sync \
  -H "Content-Type: application/json" \
  -d '{
    "productId": "product-002",
    "userId": "user-001",
    "quantity": 1,
    "amount": 99.9
  }'

# 发送到指定分区
curl -X POST http://localhost:8080/kafka/order/partition/0 \
  -H "Content-Type: application/json" \
  -d '{
    "productId": "product-003",
    "userId": "user-002",
    "quantity": 3,
    "amount": 299.9
  }'
```

### 发送用户消息
```bash
curl -X POST http://localhost:8080/kafka/user \
  -H "Content-Type: application/json" \
  -d '{
    "userId": "user-001",
    "username": "testuser",
    "email": "test@example.com",
    "action": "REGISTER"
  }'
```

### 批量发送
```bash
# 批量发送10个订单
curl "http://localhost:8080/kafka/order/batch?count=10"

# 发送示例订单
curl "http://localhost:8080/kafka/order/sample?amount=150"

# 发送示例用户
curl "http://localhost:8080/kafka/user/sample?action=LOGIN"
```

## Kafka 核心知识点演示

### 1. 生产者发送方式
- **Fire-and-Forget**: `sendAndForget()` - 最快，不保证送达
- **同步发送**: `sendSync()` - 阻塞等待，保证送达
- **异步回调**: `sendAsync()` - 推荐，高性能+可靠性

### 2. 消费者消费方式
- **基本消费**: 自动提交 offset
- **元数据消费**: 获取 topic、partition、offset 信息
- **手动确认**: 显式调用 `ack.acknowledge()`
- **批量消费**: 一次消费多条消息
- **指定分区**: 只消费特定分区

### 3. 消费者组
- 同一消息会被**多个消费者组**各消费一次（广播）
- 同一消费者组内，消息只被**一个消费者**消费（负载均衡）

### 4. 分区策略
- 相同 Key 的消息发送到同一分区（保证顺序）
- 无 Key 时轮询分配

### 5. 消息过滤
- `filterContainerFactory` 配置过滤策略
- 只处理满足条件的消息

### 6. 死信队列（DLQ）
- 消费失败的消息发送到 `dlq-topic`
- 重试3次后仍失败则进入死信队列

## 监控 Kafka

### 使用 Kafka UI
访问 http://localhost:9000 可以：
- 查看 Topics 列表
- 查看消息内容
- 查看消费者组状态
- 查看 Consumer Lag（消费延迟）

### 使用命令行
```bash
# 进入 Kafka 容器
docker exec -it kafka bash

# 查看 Topics
kafka-topics --bootstrap-server localhost:9092 --list

# 查看 Topic 详情
kafka-topics --bootstrap-server localhost:9092 --describe --topic order-topic

# 消费消息
kafka-console-consumer --bootstrap-server localhost:9092 --topic order-topic --from-beginning

# 查看消费者组
kafka-consumer-groups --bootstrap-server localhost:9092 --list

# 查看消费进度
kafka-consumer-groups --bootstrap-server localhost:9092 --describe --group order-consumer-basic
```

## 停止服务

```bash
# 停止 Kafka
docker-compose down

# 删除数据
docker-compose down -v
```
