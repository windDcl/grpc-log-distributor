package kafka;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.processor.TimestampExtractor;

import java.util.Properties;
import java.util.concurrent.CountDownLatch;

public class KafkaStreamOrderConsumer {
    public static void main(String[] args) throws InterruptedException {
        // Kafka Streams 配置
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "event-time-processor");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "10.211.55.4:9092,10.211.55.6:9092,10.211.55.7:9092");
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass().getName());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass().getName());


        // 设置事件时间提取器
        props.put(StreamsConfig.DEFAULT_TIMESTAMP_EXTRACTOR_CLASS_CONFIG, EventTimeExtractor.class.getName());

        // 创建 Kafka Streams 构建器
        StreamsBuilder builder = new StreamsBuilder();

        // 读取 event-topic
        KStream<String, String> stream = builder.stream("event-topic");

        // 打印按照时间顺序排序的消息
        stream
                .peek((key, value) -> System.out.println("Received message: " + value));

        // 启动流处理
        final KafkaStreams streams = new KafkaStreams(builder.build(), props);

        // 设置 shutdown hook 优雅地关闭 Kafka Streams
        final CountDownLatch latch = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread("streams-shutdown-hook") {
            @Override
            public void run() {
                streams.close();
                latch.countDown();
            }
        });

        // 启动 Kafka Streams 应用
        streams.start();
        latch.await();  // 等待流处理结束
    }

    // 自定义事件时间提取器（从消息中提取 timestamp 字段）
    public static class EventTimeExtractor implements TimestampExtractor {

        @Override
        public long extract(ConsumerRecord<Object, Object> record, long l) {
            // 假设消息 value 是 JSON 格式，我们从中提取时间戳
            String message = (String) record.value();

            // 提取消息中的事件时间戳（假设消息格式为 JSON）
            // 在这里，假设时间戳是字符串中的第二个字段（需要根据实际消息格式调整）
            try {
                // 解析时间戳字段（比如 JSON 格式： {"event_name":"event0", "timestamp":1633045800000}）
                long timestamp = Long.parseLong(message.split(",")[1].split(":")[1].replace("}", ""));
                return timestamp;  // 返回提取的时间戳
            } catch (Exception e) {
                // 如果解析错误，返回默认时间戳
                e.printStackTrace();
                return record.timestamp(); // 使用 Kafka 消息的原始时间戳
            }
        }
    }
}
