package com.example.logdistributor.kafka;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;

/**
 * 模拟规则更改后后端发送change-log日志
 */
public class RuleChangeProducer {
    private final KafkaProducer<String, String> producer;
    private final String topic = "dcl-rule";
    private final ObjectMapper mapper = new ObjectMapper();

    public RuleChangeProducer(String bootstrapServers) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "1");
        this.producer = new KafkaProducer<>(props);
    }

    public void sendChangeLog(String op, String id, String ruleText, String targetIp) throws Exception {
        Map<String, Object> msg = new HashMap<>();
        msg.put("op", op);
        msg.put("id", id);
        if (ruleText != null) msg.put("rule_text", ruleText);
        if (targetIp != null) msg.put("target_ip", targetIp);
        String json = mapper.writeValueAsString(msg);
        producer.send(new ProducerRecord<>(topic, id, json));
        System.out.println("已发送changelog: " + json);
    }

    public void close() {
        producer.close();
    }

    /**
     * 命令行用法：
     * insert: java RuleChangeProducer insert rule-1 "源端口=80and协议='TCP'" 10.1.1.1
     * update: java RuleChangeProducer update rule-1 "源端口=80and协议='UDP'" 10.1.1.2
     * delete: java RuleChangeProducer delete rule-1
     */
    public static void main(String[] args) throws Exception {
        if (args.length < 2) {
            System.out.println("用法: insert/update/delete ruleId [ruleText] [targetIp]");
            return;
        }
        String op = args[0];
        String id = args[1];
        String ruleText = null;
        String targetIp = null;
        if ("insert".equals(op) || "update".equals(op)) {
            if (args.length < 4) {
                System.out.println("用法: insert/update ruleId ruleText targetIp");
                return;
            }
            ruleText = args[2];
            targetIp = args[3];
        }
        String bootstrapServers = "10.211.55.4:9092,10.211.55.6:9092,10.211.55.7:9092";
        RuleChangeProducer producer = new RuleChangeProducer(bootstrapServers);
        try {
            producer.sendChangeLog(op, id, ruleText, targetIp);
        } finally {
            producer.close();
        }
    }
} 