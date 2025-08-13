package com.example.logdistributor.kafka;

import com.example.logdistributor.core.ExprTree;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import java.time.Duration;
import java.util.Collections;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import com.example.logdistributor.api.grpc.GrpcLogClient;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class LogDataConsumer implements Runnable {
    private final ExprTree exprTree;
    private final Map<String, String> ruleIpMap;
    private final String topic = "dcl-test";
    private final Properties props = new Properties();
    private final Map<String, GrpcLogClient> clientMap = new ConcurrentHashMap<>();
    private final ObjectMapper objectMapper = new ObjectMapper();
    private static final Logger log = LoggerFactory.getLogger(LogDataConsumer.class);
    private final AtomicLong processedCount = new AtomicLong(0);
    private final AtomicLong matchedCount = new AtomicLong(0);

    public LogDataConsumer(ExprTree exprTree, Map<String, String> ruleIpMap) {
        this.exprTree = exprTree;
        this.ruleIpMap = ruleIpMap;
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "10.211.55.4:9092,10.211.55.6:9092,10.211.55.7:9092");
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "cep-log-group");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "true");
    }

    private GrpcLogClient getClient(String ip) {
        return clientMap.computeIfAbsent(ip, k -> new GrpcLogClient(ip, 50051));
    }

    @Override
    public void run() {
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(Collections.singletonList(topic));
            log.info("开始消费Kafka主题: {}", topic);
            
            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(1000));
                for (ConsumerRecord<String, String> record : records) {
                    String logMessage = record.value();
                    processedCount.incrementAndGet();
                    
                    Set<String> matched;
                    synchronized (exprTree) {
                        matched = exprTree.matchLog(logMessage);
                    }
                    
                    if (!matched.isEmpty()) {
                        matchedCount.addAndGet(matched.size());
                        log.debug("[Kafka日志] {}", logMessage);
                        log.debug("[命中的规则] {}", matched);
                        
                        // 使用流式gRPC发送匹配的日志
                        for (String ruleId : matched) {
                            String ip = ruleIpMap.get(ruleId);
                            if (ip != null) {
                                GrpcLogClient client = getClient(ip);
                                try {
                                    HashMap<String, Object> msg = new HashMap<>();
                                    msg.put("ruleId", ruleId);
                                    msg.put("log", logMessage);
                                    msg.put("sendTs", System.currentTimeMillis());
                                    String sendMsg = objectMapper.writeValueAsString(msg);
                                    
                                    // 使用流式gRPC发送
                                    client.sendLogStream(ip, sendMsg);
                                } catch (Exception e) {
                                    log.error("[gRPC流式发送] 序列化失败: {}", e.getMessage());
                                }
                            }
                        }
                    }
                    
                    // 每处理1000条消息打印一次统计信息
                    if (processedCount.get() % 1000 == 0) {
                        log.info("[Kafka消费者] 已处理: {}, 匹配规则: {}, 匹配率: {:.2f}%", 
                                processedCount.get(), matchedCount.get(), 
                                (matchedCount.get() * 100.0 / processedCount.get()));
                    }
                }
            }
        } catch (Exception e) {
            log.error("Kafka消费异常: ", e);
        } finally {
            // 关闭所有gRPC客户端连接
            clientMap.values().forEach(GrpcLogClient::shutdown);
            log.info("[Kafka消费者] 消费结束，总共处理: {} 条消息，匹配: {} 条规则", 
                    processedCount.get(), matchedCount.get());
        }
    }
} 