package com.example.logdistributor.kafka;

/**
 * 有序消费者配置类
 * 集中管理所有可配置参数，便于调优
 */
public class OrderedConsumerConfig {
    
    // 内存控制参数
    private int maxBufferSize = 10000;           // 最大缓冲队列大小
    private int batchSize = 100;                 // 批量处理大小
    private long maxDelayMs = 1000;              // 最大容忍延迟（毫秒）
    
    // CPU控制参数
    private long processIntervalMs = 100;        // 处理间隔（毫秒）
    private int maxPollRecords = 500;            // 单次最大拉取记录数
    private long fetchMaxWaitMs = 100;           // 拉取最大等待时间
    private int processingSemaphorePermits = 10; // 处理信号量许可数
    
    // 时间控制参数
    private long consumerPollTimeoutMs = 100;    // 消费者拉取超时时间
    private long semaphoreTimeoutMs = 100;       // 信号量获取超时时间
    private long errorWaitMs = 1000;             // 异常后等待时间
    
    // 默认构造函数
    public OrderedConsumerConfig() {}
    
    // 带参数的构造函数
    public OrderedConsumerConfig(int maxBufferSize, int batchSize, long maxDelayMs) {
        this.maxBufferSize = maxBufferSize;
        this.batchSize = batchSize;
        this.maxDelayMs = maxDelayMs;
    }
    
    // Getters and Setters
    public int getMaxBufferSize() { return maxBufferSize; }
    public void setMaxBufferSize(int maxBufferSize) { this.maxBufferSize = maxBufferSize; }
    
    public int getBatchSize() { return batchSize; }
    public void setBatchSize(int batchSize) { this.batchSize = batchSize; }
    
    public long getMaxDelayMs() { return maxDelayMs; }
    public void setMaxDelayMs(long maxDelayMs) { this.maxDelayMs = maxDelayMs; }
    
    public long getProcessIntervalMs() { return processIntervalMs; }
    public void setProcessIntervalMs(long processIntervalMs) { this.processIntervalMs = processIntervalMs; }
    
    public int getMaxPollRecords() { return maxPollRecords; }
    public void setMaxPollRecords(int maxPollRecords) { this.maxPollRecords = maxPollRecords; }
    
    public long getFetchMaxWaitMs() { return fetchMaxWaitMs; }
    public void setFetchMaxWaitMs(long fetchMaxWaitMs) { this.fetchMaxWaitMs = fetchMaxWaitMs; }
    
    public int getProcessingSemaphorePermits() { return processingSemaphorePermits; }
    public void setProcessingSemaphorePermits(int processingSemaphorePermits) { this.processingSemaphorePermits = processingSemaphorePermits; }
    
    public long getConsumerPollTimeoutMs() { return consumerPollTimeoutMs; }
    public void setConsumerPollTimeoutMs(long consumerPollTimeoutMs) { this.consumerPollTimeoutMs = consumerPollTimeoutMs; }
    
    public long getSemaphoreTimeoutMs() { return semaphoreTimeoutMs; }
    public void setSemaphoreTimeoutMs(long semaphoreTimeoutMs) { this.semaphoreTimeoutMs = semaphoreTimeoutMs; }
    
    public long getErrorWaitMs() { return errorWaitMs; }
    public void setErrorWaitMs(long errorWaitMs) { this.errorWaitMs = errorWaitMs; }
    
    // 预设配置
    public static OrderedConsumerConfig highThroughputConfig() {
        OrderedConsumerConfig config = new OrderedConsumerConfig();
        config.setMaxBufferSize(50000);
        config.setBatchSize(500);
        config.setMaxDelayMs(500);
        config.setProcessIntervalMs(50);
        config.setMaxPollRecords(1000);
        config.setProcessingSemaphorePermits(20);
        return config;
    }
    
    public static OrderedConsumerConfig lowLatencyConfig() {
        OrderedConsumerConfig config = new OrderedConsumerConfig();
        config.setMaxBufferSize(5000);
        config.setBatchSize(50);
        config.setMaxDelayMs(100);
        config.setProcessIntervalMs(20);
        config.setMaxPollRecords(200);
        config.setProcessingSemaphorePermits(5);
        return config;
    }
    
    public static OrderedConsumerConfig balancedConfig() {
        OrderedConsumerConfig config = new OrderedConsumerConfig();
        config.setMaxBufferSize(20000);
        config.setBatchSize(200);
        config.setMaxDelayMs(1000);
        config.setProcessIntervalMs(100);
        config.setMaxPollRecords(500);
        config.setProcessingSemaphorePermits(10);
        return config;
    }
    
    @Override
    public String toString() {
        return "OrderedConsumerConfig{" +
                "maxBufferSize=" + maxBufferSize +
                ", batchSize=" + batchSize +
                ", maxDelayMs=" + maxDelayMs +
                ", processIntervalMs=" + processIntervalMs +
                ", maxPollRecords=" + maxPollRecords +
                ", fetchMaxWaitMs=" + fetchMaxWaitMs +
                ", processingSemaphorePermits=" + processingSemaphorePermits +
                ", consumerPollTimeoutMs=" + consumerPollTimeoutMs +
                ", semaphoreTimeoutMs=" + semaphoreTimeoutMs +
                ", errorWaitMs=" + errorWaitMs +
                '}';
    }
}
