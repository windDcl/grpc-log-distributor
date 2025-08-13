package com.example.logdistributor;

import java.util.Map;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;

import com.alibaba.fastjson.JSONObject;
import com.example.logdistributor.core.*;
import com.example.logdistributor.kafka.LogDataConsumer;
import com.example.logdistributor.kafka.RuleChangeConsumer;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Properties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class Main {
    private static final Logger log = LoggerFactory.getLogger(Main.class);
    public static void main(String[] args) {
        ExprTree exprTree = new ExprTree();
        Map<String, List<List<AtomExpr>>> ruleIdToDnf = new ConcurrentHashMap<>();
        Map<String, String> ruleIpMap = new ConcurrentHashMap<>();

        // 1. 获取dcl-rule各分区end offset
        Properties kafkaProps = new Properties();
        kafkaProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "10.211.55.4:9092,10.211.55.6:9092,10.211.55.7:9092");
        kafkaProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        kafkaProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        kafkaProps.put(ConsumerConfig.GROUP_ID_CONFIG, "offset-capture-group-" + System.currentTimeMillis());
        KafkaConsumer<String, String> offsetConsumer = new KafkaConsumer<>(kafkaProps);
        List<TopicPartition> partitions = new ArrayList<>();
        for (org.apache.kafka.common.PartitionInfo pi : offsetConsumer.partitionsFor("dcl-rule")) {
            partitions.add(new TopicPartition("dcl-rule", pi.partition()));
        }
        offsetConsumer.assign(partitions);
        offsetConsumer.seekToEnd(partitions);
        Map<TopicPartition, Long> endOffsets = new HashMap<>();
        for (TopicPartition tp : partitions) {
            endOffsets.put(tp, offsetConsumer.position(tp));
        }
        offsetConsumer.close();

        // 2. 全量加载MySQL规则表
        String jdbcUrl = "jdbc:mysql://localhost:3306/rmk?useSSL=false&serverTimezone=UTC";
        String user = "root";
        String password = "12345678";
        String table = "rules";
        try (Connection conn = DriverManager.getConnection(jdbcUrl, user, password)) {
            Statement stmt = conn.createStatement();
            ResultSet rs = stmt.executeQuery("SELECT * FROM " + table);
            while (rs.next()) {
                if (rs.getInt("status") == 0){
                    continue;
                }
                JSONObject ruleSettingsObj = JSONObject.parseObject(rs.getString("rule_settings"));
                String id = rs.getString("id");
                String ruleText = getRuleText(ruleSettingsObj);
                String ip = rs.getString("ip");
                Parser parser = new Parser(ruleText);
                Expr expr = parser.parse();
                List<List<AtomExpr>> dnf = DnfUtils.toDnf(expr);
                exprTree.insertRule(dnf, id);
                ruleIdToDnf.put(id, dnf);
                ruleIpMap.put(id, ip);
            }
            log.info("[主程序] 已全量加载MySQL规则表，规则数: {}", ruleIdToDnf.size());
        } catch (Exception e) {
            log.error("[主程序] 加载MySQL规则表失败: {}", e.getMessage(), e);
        }

        // 启动规则变更消费线程
        RuleChangeConsumer ruleConsumer = new RuleChangeConsumer(exprTree, ruleIdToDnf, ruleIpMap, endOffsets);
        Thread ruleThread = new Thread(ruleConsumer, "RuleChangeConsumer");
        ruleThread.start();

        // 启动日志数据消费线程
        LogDataConsumer logConsumer = new LogDataConsumer(exprTree, ruleIpMap);
        Thread logThread = new Thread(logConsumer, "LogDataConsumer");
        logThread.start();

        log.info("主程序已启动，规则和日志消费线程正在运行...");
    }

    private static String getRuleText(JSONObject ruleSettingsObj) {
        if (ruleSettingsObj.getString("template_id").equals("any_match") || ruleSettingsObj.getString("template_id").equals("having_count") ){
            return ruleSettingsObj.getString("filter_condition");
        }
        throw new RuntimeException("过滤条件为空！");
    }
} 