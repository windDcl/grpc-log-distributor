package com.example.logdistributor.kafka;

import com.example.logdistributor.core.*;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.core.type.TypeReference;
import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import org.apache.kafka.common.TopicPartition;

public class RuleChangeConsumer implements Runnable {
    private final ExprTree exprTree;
    private final Map<String, List<List<AtomExpr>>> ruleIdToDnf;
    private final Map<String, String> ruleIpMap;
    private final String topic = "dcl-rule";
    private final Properties props = new Properties();
    private final Map<TopicPartition, Long> startOffsets;

    public RuleChangeConsumer(ExprTree exprTree, Map<String, List<List<AtomExpr>>> ruleIdToDnf, Map<String, String> ruleIpMap, Map<TopicPartition, Long> startOffsets) {
        this.exprTree = exprTree;
        this.ruleIdToDnf = ruleIdToDnf;
        this.ruleIpMap = ruleIpMap;
        this.startOffsets = startOffsets;
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "10.211.55.4:9092,10.211.55.6:9092,10.211.55.7:9092");
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "cep-rule-group");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "true");
    }
    // 兼容老构造方法
    public RuleChangeConsumer(ExprTree exprTree, Map<String, List<List<AtomExpr>>> ruleIdToDnf, Map<String, String> ruleIpMap) {
        this(exprTree, ruleIdToDnf, ruleIpMap, null);
    }

    /*
        {
            "op": "insert", // 或 "update", "delete"
            "id": "rule-123",
            "rule_text": "源端口=80and协议='TCP'",
            "target_ip": "10.1.1.1"
        }
     */
    @Override
    public void run() {
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            if (startOffsets != null && !startOffsets.isEmpty()) {
                consumer.assign(startOffsets.keySet());
                for (Map.Entry<TopicPartition, Long> entry : startOffsets.entrySet()) {
                    consumer.seek(entry.getKey(), entry.getValue());
                }
            } else {
                consumer.subscribe(Collections.singletonList(topic));
            }
            ObjectMapper mapper = new ObjectMapper();
            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(1000));
                for (ConsumerRecord<String, String> record : records) {
                    String msg = record.value();
                    try {
                        Map<String, Object> obj = mapper.readValue(msg, new TypeReference<Map<String, Object>>(){});
                        String op = (String) obj.get("op");
                        String id = (String) obj.get("id");
                        if ("insert".equals(op) || "update".equals(op)) {
                            String ruleText = (String) obj.get("rule_text");
                            String ip = (String) obj.get("target_ip");
                            Parser parser = new Parser(ruleText);
                            Expr expr = parser.parse();
                            List<List<AtomExpr>> dnf = DnfUtils.toDnf(expr);
                            synchronized (exprTree) {
                                if ("insert".equals(op)) {
                                    exprTree.insertRule(dnf, id);
                                } else {
                                    List<List<AtomExpr>> oldDnf = ruleIdToDnf.get(id);
                                    exprTree.updateRule(oldDnf, dnf, id);
                                }
                                ruleIdToDnf.put(id, dnf);
                                ruleIpMap.put(id, ip);
                            }
                            System.out.println("[规则同步] " + op + ": " + id + " => " + ruleText + ", ip=" + ip);
                        } else if ("delete".equals(op)) {
                            synchronized (exprTree) {
                                List<List<AtomExpr>> oldDnf = ruleIdToDnf.get(id);
                                exprTree.removeRule(oldDnf, id);
                                ruleIdToDnf.remove(id);
                                ruleIpMap.remove(id);
                            }
                            System.out.println("[规则同步] 删除: " + id);
                        }
                    } catch (Exception e) {
                        System.err.println("[规则同步] 处理changelog异常: " + e.getMessage());
                    }
                }
            }
        }
    }
} 