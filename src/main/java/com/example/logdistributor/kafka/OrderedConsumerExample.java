package com.example.logdistributor.kafka;

import com.example.logdistributor.core.ExprTree;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * 有序消费者使用示例
 * 展示如何使用不同的配置来启动消费者
 */
public class OrderedConsumerExample {
    private static final Logger log = LoggerFactory.getLogger(OrderedConsumerExample.class);
    
    public static void main(String[] args) {
        // 创建规则树（这里需要根据实际情况创建）
        ExprTree exprTree = createExprTree();
        
        // 创建规则IP映射
        Map<String, String> ruleIpMap = createRuleIpMap();
        
        // 示例1：使用平衡配置（默认）
        log.info("=== 启动平衡配置消费者 ===");
        OrderedConsumerConfig balancedConfig = OrderedConsumerConfig.balancedConfig();
        log.info("配置: {}", balancedConfig);
        
        OrderedLogConsumer balancedConsumer = new OrderedLogConsumer(
            exprTree, ruleIpMap, "dcl-test", balancedConfig
        );
        
        // 示例2：使用高吞吐量配置
        log.info("=== 启动高吞吐量配置消费者 ===");
        OrderedConsumerConfig highThroughputConfig = OrderedConsumerConfig.highThroughputConfig();
        log.info("配置: {}", highThroughputConfig);
        
        OrderedLogConsumer highThroughputConsumer = new OrderedLogConsumer(
            exprTree, ruleIpMap, "dcl-test", highThroughputConfig
        );
        
        // 示例3：使用低延迟配置
        log.info("=== 启动低延迟配置消费者 ===");
        OrderedConsumerConfig lowLatencyConfig = OrderedConsumerConfig.lowLatencyConfig();
        log.info("配置: {}", lowLatencyConfig);
        
        OrderedLogConsumer lowLatencyConsumer = new OrderedLogConsumer(
            exprTree, ruleIpMap, "dcl-test", lowLatencyConfig
        );
        
        // 示例4：自定义配置
        log.info("=== 启动自定义配置消费者 ===");
        OrderedConsumerConfig customConfig = new OrderedConsumerConfig();
        customConfig.setMaxBufferSize(15000);
        customConfig.setBatchSize(150);
        customConfig.setMaxDelayMs(800);
        customConfig.setProcessIntervalMs(80);
        customConfig.setMaxPollRecords(600);
        customConfig.setProcessingSemaphorePermits(15);
        log.info("自定义配置: {}", customConfig);
        
        OrderedLogConsumer customConsumer = new OrderedLogConsumer(
            exprTree, ruleIpMap, "dcl-test", customConfig
        );
        
        // 启动消费者（这里只启动一个作为示例）
        Thread consumerThread = new Thread(balancedConsumer);
        consumerThread.setDaemon(true);
        consumerThread.start();
        
        // 启动统计信息打印
        ScheduledExecutorService statsScheduler = Executors.newSingleThreadScheduledExecutor();
        statsScheduler.scheduleAtFixedRate(() -> {
            balancedConsumer.printStats();
        }, 10, 30, TimeUnit.SECONDS);
        
        // 运行一段时间后关闭
        try {
            Thread.sleep(60000); // 运行1分钟
            log.info("示例运行完成，关闭消费者");
            balancedConsumer.shutdown();
            statsScheduler.shutdown();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.info("示例被中断");
        }
    }
    
    private static ExprTree createExprTree() {
        // 这里需要根据实际情况创建规则树
        // 暂时返回null，实际使用时需要创建
        log.warn("需要创建实际的规则树");
        return null;
    }
    
    private static Map<String, String> createRuleIpMap() {
        Map<String, String> ruleIpMap = new HashMap<>();
        ruleIpMap.put("rule1", "192.168.1.100");
        ruleIpMap.put("rule2", "192.168.1.101");
        ruleIpMap.put("rule3", "192.168.1.102");
        return ruleIpMap;
    }
    
    /**
     * 启动单个消费者的便捷方法
     */
    public static OrderedLogConsumer startConsumer(
            ExprTree exprTree, 
            Map<String, String> ruleIpMap, 
            String topic, 
            OrderedConsumerConfig config) {
        
        OrderedLogConsumer consumer = new OrderedLogConsumer(exprTree, ruleIpMap, topic, config);
        Thread thread = new Thread(consumer);
        thread.setDaemon(true);
        thread.start();
        
        log.info("已启动消费者，主题: {}, 配置: {}", topic, config);
        return consumer;
    }
    
    /**
     * 启动多个消费者的便捷方法
     */
    public static void startMultipleConsumers(
            ExprTree exprTree,
            Map<String, String> ruleIpMap,
            String topic,
            OrderedConsumerConfig config,
            int consumerCount) {
        
        log.info("启动 {} 个消费者，主题: {}", consumerCount, topic);
        
        for (int i = 0; i < consumerCount; i++) {
            OrderedConsumerConfig consumerConfig = new OrderedConsumerConfig();
            consumerConfig.setMaxBufferSize(config.getMaxBufferSize() / consumerCount);
            consumerConfig.setBatchSize(config.getBatchSize());
            consumerConfig.setMaxDelayMs(config.getMaxDelayMs());
            consumerConfig.setProcessIntervalMs(config.getProcessIntervalMs());
            consumerConfig.setMaxPollRecords(config.getMaxPollRecords() / consumerCount);
            consumerConfig.setProcessingSemaphorePermits(config.getProcessingSemaphorePermits() / consumerCount);
            
            OrderedLogConsumer consumer = new OrderedLogConsumer(exprTree, ruleIpMap, topic, consumerConfig);
            Thread thread = new Thread(consumer);
            thread.setDaemon(true);
            thread.start();
            
            log.info("已启动消费者 {}，配置: {}", i + 1, consumerConfig);
        }
    }
}
