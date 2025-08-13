package com.example.logdistributor.kafka;

import com.example.logdistributor.core.ExprTree;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 有序消费者性能测试
 * 测试不同配置下的性能表现
 */
public class OrderedConsumerPerformanceTest {
    private static final Logger log = LoggerFactory.getLogger(OrderedConsumerPerformanceTest.class);
    
    // 测试参数
    private static final int TEST_DURATION_SECONDS = 60;
    private static final int STATS_INTERVAL_SECONDS = 10;
    
    public static void main(String[] args) {
        log.info("开始有序消费者性能测试，测试时长: {} 秒", TEST_DURATION_SECONDS);
        
        // 创建测试环境
        ExprTree exprTree = createTestExprTree();
        Map<String, String> ruleIpMap = createTestRuleIpMap();
        
        // 测试不同配置
        testConfiguration("平衡配置", OrderedConsumerConfig.balancedConfig(), exprTree, ruleIpMap);
        testConfiguration("高吞吐量配置", OrderedConsumerConfig.highThroughputConfig(), exprTree, ruleIpMap);
        testConfiguration("低延迟配置", OrderedConsumerConfig.lowLatencyConfig(), exprTree, ruleIpMap);
        
        log.info("所有配置测试完成");
    }
    
    private static void testConfiguration(String configName, OrderedConsumerConfig config, 
                                       ExprTree exprTree, Map<String, String> ruleIpMap) {
        log.info("=== 测试配置: {} ===", configName);
        log.info("配置详情: {}", config);
        
        // 创建消费者
        OrderedLogConsumer consumer = new OrderedLogConsumer(exprTree, ruleIpMap, "test-topic", config);
        
        // 启动消费者
        Thread consumerThread = new Thread(consumer);
        consumerThread.setDaemon(true);
        consumerThread.start();
        
        // 等待启动
        try {
            Thread.sleep(2000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return;
        }
        
        // 记录开始时间
        long startTime = System.currentTimeMillis();
        long lastStatsTime = startTime;
        
        // 测试循环
        while (System.currentTimeMillis() - startTime < TEST_DURATION_SECONDS * 1000) {
            try {
                Thread.sleep(1000);
                
                // 定期打印统计信息
                if (System.currentTimeMillis() - lastStatsTime >= STATS_INTERVAL_SECONDS * 1000) {
                    consumer.printStats();
                    lastStatsTime = System.currentTimeMillis();
                }
                
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
        
        // 打印最终统计
        log.info("=== {} 最终统计 ===", configName);
        consumer.printStats();
        
        // 关闭消费者
        consumer.shutdown();
        
        try {
            consumerThread.join(5000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        
        log.info("=== {} 测试完成 ===", configName);
    }
    
    /**
     * 压力测试 - 模拟高负载场景
     */
    public static void stressTest(OrderedConsumerConfig config, int messageCount, int threadCount) {
        log.info("开始压力测试: 消息数={}, 线程数={}", messageCount, threadCount);
        
        ExprTree exprTree = createTestExprTree();
        Map<String, String> ruleIpMap = createTestRuleIpMap();
        
        // 创建消费者
        OrderedLogConsumer consumer = new OrderedLogConsumer(exprTree, ruleIpMap, "stress-test-topic", config);
        
        // 启动消费者
        Thread consumerThread = new Thread(consumer);
        consumerThread.setDaemon(true);
        consumerThread.start();
        
        // 等待启动
        try {
            Thread.sleep(2000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return;
        }
        
        // 启动监控线程
        AtomicLong processedCount = new AtomicLong(0);
        CountDownLatch latch = new CountDownLatch(threadCount);
        
        // 启动多个监控线程
        for (int i = 0; i < threadCount; i++) {
            Thread monitorThread = new Thread(() -> {
                try {
                    while (!Thread.currentThread().isInterrupted()) {
                        consumer.printStats();
                        Thread.sleep(5000);
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } finally {
                    latch.countDown();
                }
            });
            monitorThread.setDaemon(true);
            monitorThread.start();
        }
        
        // 等待测试完成
        try {
            latch.await(TEST_DURATION_SECONDS, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        
        // 打印最终统计
        log.info("=== 压力测试最终统计 ===");
        consumer.printStats();
        
        // 关闭消费者
        consumer.shutdown();
        
        try {
            consumerThread.join(5000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        
        log.info("压力测试完成");
    }
    
    /**
     * 内存使用测试
     */
    public static void memoryTest(OrderedConsumerConfig config) {
        log.info("开始内存使用测试");
        
        ExprTree exprTree = createTestExprTree();
        Map<String, String> ruleIpMap = createTestRuleIpMap();
        
        // 创建消费者
        OrderedLogConsumer consumer = new OrderedLogConsumer(exprTree, ruleIpMap, "memory-test-topic", config);
        
        // 启动消费者
        Thread consumerThread = new Thread(consumer);
        consumerThread.setDaemon(true);
        consumerThread.start();
        
        // 等待启动
        try {
            Thread.sleep(2000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return;
        }
        
        // 监控内存使用
        Runtime runtime = Runtime.getRuntime();
        long startMemory = runtime.totalMemory() - runtime.freeMemory();
        
        log.info("初始内存使用: {} MB", startMemory / 1024 / 1024);
        
        // 运行一段时间
        try {
            Thread.sleep(30000); // 运行30秒
            
            long currentMemory = runtime.totalMemory() - runtime.freeMemory();
            long memoryIncrease = currentMemory - startMemory;
            
            log.info("当前内存使用: {} MB", currentMemory / 1024 / 1024);
            log.info("内存增长: {} MB", memoryIncrease / 1024 / 1024);
            
            // 打印统计信息
            consumer.printStats();
            
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        
        // 关闭消费者
        consumer.shutdown();
        
        try {
            consumerThread.join(5000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        
        log.info("内存测试完成");
    }
    
    private static ExprTree createTestExprTree() {
        // 创建测试用的规则树
        // 这里需要根据实际情况创建
        log.warn("需要创建实际的测试规则树");
        return null;
    }
    
    private static Map<String, String> createTestRuleIpMap() {
        Map<String, String> ruleIpMap = new HashMap<>();
        ruleIpMap.put("test-rule-1", "127.0.0.1:50051");
        ruleIpMap.put("test-rule-2", "127.0.0.1:50052");
        ruleIpMap.put("test-rule-3", "127.0.0.1:50053");
        return ruleIpMap;
    }
    
    /**
     * 运行所有测试
     */
    public static void runAllTests() {
        log.info("开始运行所有性能测试");
        
        // 基础配置测试
        main(new String[0]);
        
        // 压力测试
        stressTest(OrderedConsumerConfig.balancedConfig(), 100000, 3);
        
        // 内存测试
        memoryTest(OrderedConsumerConfig.balancedConfig());
        
        log.info("所有性能测试完成");
    }
}
