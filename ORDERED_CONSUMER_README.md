# 有序日志消费者 (OrderedLogConsumer)

## 概述

`OrderedLogConsumer` 是一个高效的Java单线程Kafka消费者，专门设计用于处理海量数据并保证时间戳顺序，同时严格控制内存和CPU使用。

## 核心特性

### 1. 时间戳排序
- **容忍乱序**: 支持1秒内的消息乱序，超出时间窗口的消息会被丢弃
- **时间窗口缓冲**: 使用优先级队列按时间戳排序
- **智能时间解析**: 自动从JSON消息中提取时间戳，支持多种格式

### 2. 内存控制
- **缓冲大小限制**: 可配置的最大缓冲队列大小，防止OOM
- **自动丢弃**: 当缓冲满时，自动丢弃最旧的消息
- **内存监控**: 实时监控缓冲队列大小

### 3. CPU控制
- **背压机制**: 使用信号量控制并发处理数量
- **处理频率控制**: 可配置的处理间隔，避免CPU飙升
- **批量处理**: 减少下游调用次数，提高效率

### 4. 批量处理
- **规则分组**: 按规则ID分组，批量发送到下游
- **可配置批次大小**: 根据下游处理能力调整批次大小
- **减少网络开销**: 批量发送减少gRPC调用次数

## 配置参数

### 内存控制参数
```java
maxBufferSize = 10000        // 最大缓冲队列大小
batchSize = 100              // 批量处理大小
maxDelayMs = 1000           // 最大容忍延迟（毫秒）
```

### CPU控制参数
```java
processIntervalMs = 100      // 处理间隔（毫秒）
maxPollRecords = 500         // 单次最大拉取记录数
fetchMaxWaitMs = 100         // 拉取最大等待时间
processingSemaphorePermits = 10  // 处理信号量许可数
```

### 时间控制参数
```java
consumerPollTimeoutMs = 100  // 消费者拉取超时时间
semaphoreTimeoutMs = 100     // 信号量获取超时时间
errorWaitMs = 1000           // 异常后等待时间
```

## 预设配置

### 1. 平衡配置 (balancedConfig)
```java
OrderedConsumerConfig config = OrderedConsumerConfig.balancedConfig();
```
- 适用于大多数场景
- 平衡吞吐量和延迟
- 推荐用于生产环境

### 2. 高吞吐量配置 (highThroughputConfig)
```java
OrderedConsumerConfig config = OrderedConsumerConfig.highThroughputConfig();
```
- 适用于高吞吐量场景
- 较大的缓冲和批次大小
- 容忍更高的延迟

### 3. 低延迟配置 (lowLatencyConfig)
```java
OrderedConsumerConfig config = OrderedConsumerConfig.lowLatencyConfig();
```
- 适用于低延迟场景
- 较小的缓冲和批次大小
- 更频繁的处理

## 使用方法

### 基本使用
```java
// 创建配置
OrderedConsumerConfig config = OrderedConsumerConfig.balancedConfig();

// 创建消费者
OrderedLogConsumer consumer = new OrderedLogConsumer(
    exprTree, ruleIpMap, "your-topic", config
);

// 启动消费者
Thread thread = new Thread(consumer);
thread.start();
```

### 自定义配置
```java
OrderedConsumerConfig config = new OrderedConsumerConfig();
config.setMaxBufferSize(15000);
config.setBatchSize(150);
config.setMaxDelayMs(800);
config.setProcessIntervalMs(80);
config.setMaxPollRecords(600);
config.setProcessingSemaphorePermits(15);

OrderedLogConsumer consumer = new OrderedLogConsumer(
    exprTree, ruleIpMap, "your-topic", config
);
```

### 使用便捷方法
```java
// 启动单个消费者
OrderedLogConsumer consumer = OrderedConsumerExample.startConsumer(
    exprTree, ruleIpMap, "your-topic", config
);

// 启动多个消费者
OrderedConsumerExample.startMultipleConsumers(
    exprTree, ruleIpMap, "your-topic", config, 3
);
```

## 监控和统计

### 统计信息
消费者提供详细的统计信息：
```java
consumer.printStats();
```

输出示例：
```
=== 有序日志消费者统计 ===
已处理消息: 15000
匹配规则消息: 12000
丢弃消息: 50
乱序消息: 25
当前缓冲大小: 500
处理中: false
========================
```

### 关键指标
- **已处理消息**: 从Kafka消费的总消息数
- **匹配规则消息**: 成功匹配规则的消息数
- **丢弃消息**: 因缓冲满而被丢弃的消息数
- **乱序消息**: 检测到的乱序消息数
- **当前缓冲大小**: 当前缓冲队列中的消息数

## 性能调优建议

### 1. 内存调优
- 根据可用内存调整 `maxBufferSize`
- 监控JVM堆内存使用情况
- 适当增加 `maxDelayMs` 可以减少丢弃率

### 2. CPU调优
- 根据CPU核心数调整 `processingSemaphorePermits`
- 调整 `processIntervalMs` 控制处理频率
- 监控CPU使用率，避免过载

### 3. 吞吐量调优
- 增加 `batchSize` 提高批量处理效率
- 调整 `maxPollRecords` 优化拉取性能
- 根据下游处理能力调整参数

### 4. 延迟调优
- 减少 `maxDelayMs` 降低延迟
- 减少 `processIntervalMs` 提高处理频率
- 减少 `batchSize` 提高实时性

## 错误处理

### 异常处理策略
- **Kafka异常**: 自动重试，异常后等待配置的时间
- **gRPC异常**: 记录错误日志，继续处理其他消息
- **解析异常**: 使用Kafka时间戳作为备选

### 容错机制
- 缓冲满时自动丢弃旧消息
- 处理超时时跳过当前批次
- 客户端连接失败时记录错误

## 部署建议

### 1. 单机部署
- 适用于中小规模数据
- 使用平衡配置
- 监控系统资源使用

### 2. 集群部署
- 使用多个消费者实例
- 每个实例使用不同的消费者组
- 根据实例数量调整配置参数

### 3. 容器化部署
- 设置适当的内存限制
- 配置JVM参数
- 使用健康检查

## 注意事项

### 1. 时间戳要求
- 消息必须包含时间戳字段
- 支持JSON格式的timestamp字段
- 支持ISO 8601时间字符串格式

### 2. 内存使用
- 缓冲队列会占用堆内存
- 根据消息大小调整缓冲大小
- 监控内存使用情况

### 3. 性能影响
- 时间窗口缓冲会增加延迟
- 批量处理可能影响实时性
- 根据业务需求平衡性能和延迟

## 故障排除

### 常见问题

#### 1. 内存溢出 (OOM)
- 减少 `maxBufferSize`
- 增加JVM堆内存
- 检查消息大小

#### 2. CPU使用率过高
- 增加 `processIntervalMs`
- 减少 `processingSemaphorePermits`
- 检查下游处理性能

#### 3. 消息丢失
- 检查 `maxDelayMs` 设置
- 监控缓冲队列大小
- 检查Kafka配置

#### 4. 处理延迟过高
- 减少 `maxDelayMs`
- 减少 `batchSize`
- 减少 `processIntervalMs`

### 日志分析
- 关注WARN和ERROR级别日志
- 监控统计信息变化
- 分析性能指标趋势

## 总结

`OrderedLogConsumer` 提供了一个高效、可控的Kafka消费解决方案，特别适合需要时间戳排序的海量数据处理场景。通过合理的配置和监控，可以在保证数据质量的同时，有效控制资源使用。
