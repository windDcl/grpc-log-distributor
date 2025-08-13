package com.example.logdistributor.kafka;

import com.example.logdistributor.core.ExprTree;
import com.example.logdistributor.api.grpc.GrpcLogClient;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * 高效有序日志消费者
 * 特性：
 * 1. 时间戳排序：容忍1秒乱序
 * 2. 内存控制：限制缓冲队列大小
 * 3. CPU控制：背压机制，控制处理速度
 * 4. 批量处理：减少下游调用
 */
public class OrderedLogConsumer implements Runnable {
    private static final Logger log = LoggerFactory.getLogger(OrderedLogConsumer.class);
    
    // 配置参数
    private final OrderedConsumerConfig config;
    
    private final ExprTree exprTree;
    private final Map<String, String> ruleIpMap;
    private final String topic;
    private final Properties props;
    private final Map<String, GrpcLogClient> clientMap;
    private final ObjectMapper objectMapper;
    
    // 统计信息
    private final AtomicLong processedCount = new AtomicLong(0);
    private final AtomicLong matchedCount = new AtomicLong(0);
    private final AtomicLong droppedCount = new AtomicLong(0);
    private final AtomicLong outOfOrderCount = new AtomicLong(0);
    
    // 控制标志
    private final AtomicBoolean running = new AtomicBoolean(true);
    private final AtomicBoolean processing = new AtomicBoolean(false);
    
    // 时间窗口缓冲
    private final PriorityQueue<LogRecord> timeWindowBuffer;
    private final Object bufferLock = new Object();
    
    // 背压控制
    private final Semaphore processingSemaphore;
    
    public OrderedLogConsumer(ExprTree exprTree, Map<String, String> ruleIpMap, String topic) {
        this(exprTree, ruleIpMap, topic, OrderedConsumerConfig.balancedConfig());
    }
    
    public OrderedLogConsumer(ExprTree exprTree, Map<String, String> ruleIpMap, String topic, OrderedConsumerConfig config) {
        this.exprTree = exprTree;
        this.ruleIpMap = ruleIpMap;
        this.topic = topic;
        this.config = config;
        this.props = createConsumerProperties();
        this.clientMap = new ConcurrentHashMap<>();
        this.objectMapper = new ObjectMapper();
        this.timeWindowBuffer = new PriorityQueue<>(Comparator.comparingLong(LogRecord::getTimestamp));
        this.processingSemaphore = new Semaphore(config.getProcessingSemaphorePermits());
    }
    
    private Properties createConsumerProperties() {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "10.211.55.4:9092,10.211.55.6:9092,10.211.55.7:9092");
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "ordered-log-consumer");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "true");
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, String.valueOf(config.getMaxPollRecords()));
        props.put(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, String.valueOf(config.getFetchMaxWaitMs()));
        return props;
    }
    
    @Override
    public void run() {
        log.info("开始启动有序日志消费者，主题: {}", topic);
        
        // 启动处理线程
        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
        scheduler.scheduleAtFixedRate(this::processTimeWindow, 0, config.getProcessIntervalMs(), TimeUnit.MILLISECONDS);
        
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(Collections.singletonList(topic));
            log.info("已订阅Kafka主题: {}", topic);
            
            while (running.get()) {
                try {
                    // 控制拉取频率，避免CPU飙升
                    if (processing.get()) {
                        Thread.sleep(10);
                        continue;
                    }
                    
                    ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(config.getConsumerPollTimeoutMs()));
                    if (records.isEmpty()) {
                        continue;
                    }
                    
                    // 批量添加到缓冲
                    addRecordsToBuffer(records);
                    
                } catch (Exception e) {
                    log.error("Kafka消费异常: ", e);
                    Thread.sleep(config.getErrorWaitMs()); // 异常后等待
                }
            }
        } catch (Exception e) {
            log.error("消费者运行异常: ", e);
        } finally {
            running.set(false);
            scheduler.shutdown();
            closeAllClients();
            log.info("有序日志消费者已关闭");
        }
    }
    
    private void addRecordsToBuffer(ConsumerRecords<String, String> records) {
        synchronized (bufferLock) {
            for (ConsumerRecord<String, String> record : records) {
                // 检查缓冲大小，避免OOM
                if (timeWindowBuffer.size() >= config.getMaxBufferSize()) {
                    log.warn("缓冲队列已满，丢弃最旧的消息");
                    timeWindowBuffer.poll(); // 移除最旧的消息
                    droppedCount.incrementAndGet();
                }
                
                // 解析时间戳
                long timestamp = extractTimestamp(record.value());
                if (timestamp == 0) {
                    timestamp = record.timestamp(); // 使用Kafka时间戳作为备选
                }
                
                LogRecord logRecord = new LogRecord(record.value(), timestamp, record.offset());
                timeWindowBuffer.offer(logRecord);
                processedCount.incrementAndGet();
            }
        }
    }
    
    private void processTimeWindow() {
        if (!running.get() || processing.get()) {
            return;
        }
        
        processing.set(true);
        try {
            List<LogRecord> batch = new ArrayList<>();
            long currentTime = System.currentTimeMillis();
            
            synchronized (bufferLock) {
                // 收集可以处理的消息（时间窗口内的消息）
                while (!timeWindowBuffer.isEmpty() && batch.size() < config.getBatchSize()) {
                    LogRecord record = timeWindowBuffer.peek();
                    
                    // 检查是否在时间窗口内
                    if (currentTime - record.getTimestamp() >= config.getMaxDelayMs()) {
                        timeWindowBuffer.poll();
                        batch.add(record);
                    } else {
                        break; // 等待更多时间
                    }
                }
            }
            
            if (!batch.isEmpty()) {
                processBatch(batch);
            }
            
        } catch (Exception e) {
            log.error("处理时间窗口异常: ", e);
        } finally {
            processing.set(false);
        }
    }
    
    private void processBatch(List<LogRecord> batch) {
        if (batch.isEmpty()) {
            return;
        }
        
        // 按时间戳排序
        batch.sort(Comparator.comparingLong(LogRecord::getTimestamp));
        
        // 检查乱序情况
        long lastTimestamp = 0;
        for (LogRecord record : batch) {
            if (lastTimestamp > 0 && record.getTimestamp() < lastTimestamp) {
                outOfOrderCount.incrementAndGet();
                log.debug("检测到乱序消息: 当前={}, 上一条={}", record.getTimestamp(), lastTimestamp);
            }
            lastTimestamp = record.getTimestamp();
        }
        
        // 批量处理
        try {
            if (processingSemaphore.tryAcquire(config.getSemaphoreTimeoutMs(), TimeUnit.MILLISECONDS)) {
                try {
                    processLogsInBatch(batch);
                } finally {
                    processingSemaphore.release();
                }
            } else {
                log.warn("处理信号量获取超时，跳过本批次");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.warn("处理被中断");
        }
    }
    
    private void processLogsInBatch(List<LogRecord> batch) {
        Map<String, List<String>> ruleLogsMap = new HashMap<>();
        
        // 按规则分组
        for (LogRecord record : batch) {
            try {
                Set<String> matchedRules = exprTree.matchLog(record.getLogMessage());
                for (String ruleId : matchedRules) {
                    ruleLogsMap.computeIfAbsent(ruleId, k -> new ArrayList<>()).add(record.getLogMessage());
                }
            } catch (Exception e) {
                log.error("规则匹配异常: {}", e.getMessage());
            }
        }
        
        // 批量发送到下游
        for (Map.Entry<String, List<String>> entry : ruleLogsMap.entrySet()) {
            String ruleId = entry.getKey();
            List<String> logs = entry.getValue();
            
            String ip = ruleIpMap.get(ruleId);
            if (ip != null && !logs.isEmpty()) {
                sendBatchToDownstream(ruleId, ip, logs);
                matchedCount.addAndGet(logs.size());
            }
        }
    }
    
    private void sendBatchToDownstream(String ruleId, String ip, List<String> logs) {
        GrpcLogClient client = getClient(ip);
        if (client == null) {
            return;
        }
        
        try {
            // 构建批量消息
            Map<String, Object> batchMsg = new HashMap<>();
            batchMsg.put("ruleId", ruleId);
            batchMsg.put("logs", logs);
            batchMsg.put("batchSize", logs.size());
            batchMsg.put("sendTs", System.currentTimeMillis());
            
            String sendMsg = objectMapper.writeValueAsString(batchMsg);
            
            // 发送到下游
            client.sendLogStream(ip, sendMsg);
            
        } catch (Exception e) {
            log.error("批量发送到下游失败: {}", e.getMessage());
        }
    }
    
    private GrpcLogClient getClient(String ip) {
        return clientMap.computeIfAbsent(ip, k -> {
            try {
                return new GrpcLogClient(ip, 50051);
            } catch (Exception e) {
                log.error("创建gRPC客户端失败: {}:{}", ip, e.getMessage());
                return null;
            }
        });
    }
    
    private long extractTimestamp(String logMessage) {
        try {
            // 尝试从JSON中提取时间戳字段
            Map<String, Object> logMap = objectMapper.readValue(logMessage, Map.class);
            Object tsObj = logMap.get("timestamp");
            if (tsObj instanceof Number) {
                return ((Number) tsObj).longValue();
            } else if (tsObj instanceof String) {
                // 尝试解析时间字符串
                return parseTimestampString((String) tsObj);
            }
        } catch (Exception e) {
            // 忽略解析异常，使用Kafka时间戳
        }
        return 0;
    }
    
    private long parseTimestampString(String timestampStr) {
        try {
            // 简单的ISO 8601格式解析
            if (timestampStr.contains("T")) {
                return java.time.Instant.parse(timestampStr).toEpochMilli();
            }
        } catch (Exception e) {
            // 忽略解析异常
        }
        return 0;
    }
    
    private void closeAllClients() {
        clientMap.values().forEach(client -> {
            if (client != null) {
                try {
                    client.shutdown();
                } catch (Exception e) {
                    log.error("关闭gRPC客户端异常: {}", e.getMessage());
                }
            }
        });
        clientMap.clear();
    }
    
    public void shutdown() {
        running.set(false);
    }
    
    public void printStats() {
        log.info("=== 有序日志消费者统计 ===");
        log.info("已处理消息: {}", processedCount.get());
        log.info("匹配规则消息: {}", matchedCount.get());
        log.info("丢弃消息: {}", droppedCount.get());
        log.info("乱序消息: {}", outOfOrderCount.get());
        log.info("当前缓冲大小: {}", timeWindowBuffer.size());
        log.info("处理中: {}", processing.get());
        log.info("========================");
    }
    
    // 内部日志记录类
    private static class LogRecord {
        private final String logMessage;
        private final long timestamp;
        private final long offset;
        
        public LogRecord(String logMessage, long timestamp, long offset) {
            this.logMessage = logMessage;
            this.timestamp = timestamp;
            this.offset = offset;
        }
        
        public String getLogMessage() { return logMessage; }
        public long getTimestamp() { return timestamp; }
        public long getOffset() { return offset; }
    }
}
