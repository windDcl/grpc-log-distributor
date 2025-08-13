package com.example.logdistributor.kafka;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Properties;

public class KafkaLogProducer {
    private final KafkaProducer<String, String> producer;
    private final String topic;

    public KafkaLogProducer(String bootstrapServers, String topic) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "1");
        this.producer = new KafkaProducer<>(props);
        this.topic = topic;
    }

    public void sendLog(String log) {
        ProducerRecord<String, String> record = new ProducerRecord<>(topic, log);
        producer.send(record);
    }

    public void close() {
        producer.close();
    }

    public static void main(String[] args) {
        String bootstrapServers = "10.211.55.4:9092,10.211.55.6:9092,10.211.55.7:9092";
        String topic = "dcl-test";
        KafkaLogProducer logProducer = new KafkaLogProducer(bootstrapServers, topic);
        try {
            // 批量写入测试日志
//            String[] logs = {
//                "{\"源端口\":80,\"源地址\":\"1.1.1.1\",\"协议\":\"TCP\",\"事件名称\":\"网络攻击\"}",
//                "{\"源端口\":80,\"目的地址\":\"2.2.2.2\"}",
//                "{\"事件名称\":\"网络攻击\"}",
//                "{\"源端口\":80,\"协议\":\"UDP\",\"目的地址\":\"2.2.2.2\"}",
//                "{\"协议\":\"TCP\",\"源端口\":443,\"目的端口\":8080}",
//                "{\"协议\":\"ICMP\",\"事件名称\":\"探测\",\"源地址\":\"5.5.5.5\",\"目的地址\":\"6.6.6.6\"}",
//                "{\"协议\":\"HTTP\",\"源端口\":1234}",
//                "{\"事件名称\":\"攻击测试\"}"
//            };
            String[] logs = {
                    "{ \"xdr\": \"否\",  \"threat_type\": \"弱口令\",  \"event_name\": \"终端告警\"}"
            };
            for (String log : logs) {
                logProducer.sendLog(log);
                System.out.println("已发送日志: " + log);
            }
            System.out.println("批量日志发送完成。");
        } finally {
            logProducer.close();
        }
    }
} 