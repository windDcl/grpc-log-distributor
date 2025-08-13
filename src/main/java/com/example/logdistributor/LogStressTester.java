package com.example.logdistributor;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

public class LogStressTester {
    public static void main(String[] args) throws Exception {
        // 参数：总条数、并发线程数、每条日志内容、topic
        int total = args.length > 0 ? Integer.parseInt(args[0]) : 100000;
        int threads = args.length > 1 ? Integer.parseInt(args[1]) : 8;
        String topic = args.length > 2 ? args[2] : "dcl-test";
        String bootstrapServers = "10.211.55.4:9092,10.211.55.6:9092,10.211.55.7:9092";
        String logTemplate = args.length > 3 ? args[3] : "{\"源端口\":80,\"源地址\":\"1.1.1.1\",\"协议\":\"TCP\",\"事件名称\":\"网络攻击\"}";

        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "1");
        props.put(ProducerConfig.LINGER_MS_CONFIG, 1);
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, 32 * 1024); // 32KB

        KafkaProducer<String, String> producer = new KafkaProducer<>(props);
        ExecutorService executor = Executors.newFixedThreadPool(threads);
        CountDownLatch latch = new CountDownLatch(total);
        long start = System.currentTimeMillis();

        for (int t = 0; t < threads; t++) {
            int threadId = t;
            executor.submit(() -> {
                for (int i = threadId; i < total; i += threads) {
                    long now = System.currentTimeMillis();
                    String log = logTemplate.replaceFirst("\\}$", ",\"sendTs\":" + now + "}");
                    producer.send(new ProducerRecord<>(topic, null, log), (metadata, exception) -> {
                        latch.countDown();
                    });
                }
            });
        }

        latch.await();
        long end = System.currentTimeMillis();
        System.out.println("发送完成，总耗时: " + (end - start) + " ms, 吞吐: " + (total * 1000.0 / (end - start)) + " 条/秒");
        producer.close();
        executor.shutdown();
        executor.awaitTermination(10, TimeUnit.SECONDS);
    }
} 