# 分布式规则匹配系统部署指南

## 概述

本指南将帮助你部署分布式规则匹配系统，将原有的单机规则树匹配逻辑改为分布式架构。

## 系统架构

```
┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│   Kafka集群     │    │   MySQL数据库   │    │   gRPC服务端    │
│                 │    │                 │    │                 │
│ - dcl-test      │    │ - rules表       │    │ - 日志接收      │
│ - dcl-rule      │    │ - 规则存储      │    │ - 规则处理      │
└─────────────────┘    └─────────────────┘    └─────────────────┘
         │                       │                       │
         │                       │                       │
         ▼                       ▼                       ▼
┌─────────────────────────────────────────────────────────────────┐
│                    分布式规则匹配系统                            │
│                                                                 │
│  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐            │
│  │   分片1     │  │   分片2     │  │   分片N     │            │
│  │             │  │             │  │             │            │
│  │ - ExprTree  │  │ - ExprTree  │  │ - ExprTree  │            │
│  │ - 本地内存  │  │ - 本地内存  │  │ - 本地内存  │            │
│  └─────────────┘  └─────────────┘  └─────────────┘            │
│                                                                 │
│  - 规则变更消费者 (Kafka)                                        │
│  - 日志匹配消费者 (Kafka)                                        │
│  - 分片路由和负载均衡                                            │
└─────────────────────────────────────────────────────────────────┘
```

## 环境要求

### 基础环境
- Java 8+
- Maven 3.6+
- MySQL 5.7+
- Kafka 2.8+
- Redis 6.0+ (可选，用于Redis方案)

### 硬件要求
- CPU: 4核心以上
- 内存: 8GB以上
- 磁盘: 100GB以上
- 网络: 千兆网卡

## 部署步骤

### 1. 环境准备

#### 1.1 安装Java和Maven
```bash
# 安装Java 8
sudo apt-get update
sudo apt-get install openjdk-8-jdk

# 安装Maven
sudo apt-get install maven

# 验证安装
java -version
mvn -version
```

#### 1.2 配置MySQL
```sql
-- 创建数据库
CREATE DATABASE rmk CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;

-- 创建规则表
CREATE TABLE rules (
    id VARCHAR(100) PRIMARY KEY,
    rule_text TEXT NOT NULL,
    target_ip VARCHAR(50) NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
);

-- 创建索引
CREATE INDEX idx_target_ip ON rules(target_ip);
CREATE INDEX idx_updated_at ON rules(updated_at);
```

#### 1.3 配置Kafka
```bash
# 启动Zookeeper
bin/zookeeper-server-start.sh config/zookeeper.properties &

# 启动Kafka
bin/kafka-server-start.sh config/server.properties &

# 创建主题
bin/kafka-topics.sh --create --topic dcl-test --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1
bin/kafka-topics.sh --create --topic dcl-rule --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1
```

### 2. 编译和打包

#### 2.1 克隆代码
```bash
git clone <your-repository-url>
cd grpc-log-distributor
```

#### 2.2 编译项目
```bash
mvn clean compile
```

#### 2.3 打包
```bash
mvn package -DskipTests
```

### 3. 配置系统

#### 3.1 创建配置文件
```bash
mkdir -p config
```

创建 `config/application.properties`:
```properties
# 数据库配置
db.url=jdbc:mysql://localhost:3306/rmk?useSSL=false&serverTimezone=UTC
db.username=root
db.password=12345678

# Kafka配置
kafka.bootstrap.servers=localhost:9092
kafka.log.topic=dcl-test
kafka.rule.topic=dcl-rule
kafka.group.id=cep-group

# 分布式配置
distributed.shard.count=8
distributed.nodes=node1,node2,node3,node4

# gRPC配置
grpc.server.port=50051

# 日志配置
logging.level.com.example.wind=INFO
logging.file.name=logs/grpc-log-distributor.log
```

#### 3.2 创建启动脚本
创建 `start_distributed.sh`:
```bash
#!/bin/bash

# 设置Java参数
export JAVA_OPTS="-Xms4g -Xmx8g -XX:+UseG1GC -XX:MaxGCPauseMillis=200"

# 设置应用参数
export APP_OPTS="-Dspring.profiles.active=distributed"

# 创建日志目录
mkdir -p logs

# 启动分布式版本
echo "启动分布式规则匹配系统..."
java $JAVA_OPTS $APP_OPTS -cp target/classes:target/dependency/* com.example.wind.test_distributor_tree.DistributedMain
```

### 4. 部署和启动

#### 4.1 单节点部署
```bash
# 给启动脚本执行权限
chmod +x start_distributed.sh

# 启动系统
./start_distributed.sh
```

#### 4.2 多节点部署
```bash
# 节点1
ssh node1 "cd /path/to/grpc-log-distributor && ./start_distributed.sh" &

# 节点2
ssh node2 "cd /path/to/grpc-log-distributor && ./start_distributed.sh" &

# 节点3
ssh node3 "cd /path/to/grpc-log-distributor && ./start_distributed.sh" &

# 节点4
ssh node4 "cd /path/to/grpc-log-distributor && ./start_distributed.sh" &
```

### 5. 验证部署

#### 5.1 检查系统状态
```bash
# 检查进程
ps aux | grep DistributedMain

# 检查日志
tail -f logs/grpc-log-distributor.log

# 检查端口
netstat -tlnp | grep 50051
```

#### 5.2 测试规则插入
```sql
-- 插入测试规则
INSERT INTO rules (id, rule_text, target_ip) VALUES 
('test-rule-1', '源端口=80and协议=''TCP''', '192.168.1.100'),
('test-rule-2', '目的地址=''192.168.1.1''and事件名称=''网络攻击''', '192.168.1.101');
```

#### 5.3 测试日志匹配
```bash
# 发送测试日志到Kafka
echo '{"源端口":80,"协议":"TCP","事件名称":"网络攻击"}' | \
kafka-console-producer.sh --topic dcl-test --bootstrap-server localhost:9092
```

## 监控和维护

### 1. 性能监控

#### 1.1 系统指标
- CPU使用率
- 内存使用率
- 磁盘I/O
- 网络流量

#### 1.2 应用指标
- 规则匹配QPS
- 平均响应时间
- 错误率
- 分片负载均衡情况

#### 1.3 监控脚本
创建 `monitor.sh`:
```bash
#!/bin/bash

echo "=== 分布式规则匹配系统监控 ==="
echo "时间: $(date)"
echo

# 检查进程
echo "进程状态:"
ps aux | grep DistributedMain | grep -v grep
echo

# 检查内存使用
echo "内存使用:"
free -h
echo

# 检查日志
echo "最新日志:"
tail -n 10 logs/grpc-log-distributor.log
echo

# 检查分片状态
echo "分片状态:"
curl -s http://localhost:8080/health/shard-status
echo
```

### 2. 故障处理

#### 2.1 常见问题

**问题1: 规则同步失败**
```bash
# 检查Kafka连接
kafka-console-consumer.sh --topic dcl-rule --bootstrap-server localhost:9092 --from-beginning

# 检查MySQL连接
mysql -u root -p -e "SELECT COUNT(*) FROM rules;"
```

**问题2: 日志匹配性能下降**
```bash
# 检查分片负载
curl -s http://localhost:8080/health/shard-stats

# 检查GC情况
jstat -gc <pid> 1000 10
```

**问题3: 内存不足**
```bash
# 增加堆内存
export JAVA_OPTS="-Xms8g -Xmx16g"

# 检查内存泄漏
jmap -histo <pid> | head -20
```

#### 2.2 重启流程
```bash
# 优雅停止
pkill -f DistributedMain

# 等待进程结束
sleep 10

# 重新启动
./start_distributed.sh
```

### 3. 扩容和缩容

#### 3.1 增加节点
```bash
# 1. 在新节点上部署代码
scp -r grpc-log-distributor/ new-node:/path/to/

# 2. 更新配置文件中的节点列表
# 修改 config/application.properties 中的 distributed.nodes

# 3. 重启所有节点
./restart_all.sh
```

#### 3.2 减少节点
```bash
# 1. 停止要移除的节点
ssh node-to-remove "pkill -f DistributedMain"

# 2. 更新配置文件
# 从 distributed.nodes 中移除对应节点

# 3. 重启剩余节点
./restart_all.sh
```

## 性能优化

### 1. JVM调优
```bash
# 生产环境推荐配置
export JAVA_OPTS="
-Xms8g -Xmx16g
-XX:+UseG1GC
-XX:MaxGCPauseMillis=200
-XX:+UnlockExperimentalVMOptions
-XX:+UseStringDeduplication
-XX:+UseCompressedOops
-XX:+UseCompressedClassPointers
"
```

### 2. 分片优化
```java
// 根据规则数量调整分片数
int shardCount = Math.max(8, ruleCount / 10000);

// 使用一致性哈希优化负载均衡
// 实现见 ShardedDistributedExprTree 类
```

### 3. 缓存优化
```java
// 添加本地缓存
private final Map<String, Set<String>> localCache = new ConcurrentHashMap<>();

// 缓存热点规则匹配结果
public Set<String> matchLogWithCache(String jsonLog) {
    String cacheKey = generateCacheKey(jsonLog);
    Set<String> cached = localCache.get(cacheKey);
    if (cached != null) {
        return cached;
    }
    
    Set<String> result = matchLog(jsonLog);
    localCache.put(cacheKey, result);
    return result;
}
```

## 安全考虑

### 1. 网络安全
- 使用防火墙限制端口访问
- 配置SSL/TLS加密
- 实施网络隔离

### 2. 数据安全
- 数据库访问权限控制
- 敏感数据加密存储
- 定期数据备份

### 3. 应用安全
- 输入验证和过滤
- SQL注入防护
- 日志脱敏

## 总结

通过以上步骤，你可以成功部署分布式规则匹配系统。系统具有以下优势：

1. **高可用性**: 多节点部署，无单点故障
2. **高性能**: 分片并行处理，支持水平扩展
3. **易维护**: 模块化设计，便于监控和故障处理
4. **可扩展**: 支持动态扩容和缩容

建议在生产环境中：
- 使用容器化部署（Docker/Kubernetes）
- 实施完整的监控和告警体系
- 建立自动化运维流程
- 定期进行性能测试和优化 