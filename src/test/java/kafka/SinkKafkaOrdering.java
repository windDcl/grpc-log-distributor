package kafka;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import java.util.Properties;
import java.util.concurrent.ExecutionException;

public class SinkKafkaOrdering {
    public static void main(String[] args) throws ExecutionException, InterruptedException {
        // Kafka 配置
        Properties props = new Properties();
        props.put("bootstrap.servers", "10.211.55.4:9092,10.211.55.6:9092,10.211.55.7:9092");
        props.put("key.serializer", StringSerializer.class.getName());
        props.put("value.serializer", StringSerializer.class.getName());

        KafkaProducer<String, String> producer = new KafkaProducer<>(props);

        // 模拟事件消息
        for (int i = 0; i < 10000; i++) {
            long eventTime = System.currentTimeMillis();  // 事件时间戳
            String message = "{\"event_name\":\"event" + i + "\", \"timestamp\":" + eventTime + "}";

            // 发送消息，设置事件时间作为消息的时间戳
            ProducerRecord<String, String> record = new ProducerRecord<>(
                    "event-topic", null, eventTime, "key-" + i, message);

            producer.send(record).get();  // 阻塞等待消息发送成功
            System.out.println("Sent message: " + message);
        }

        producer.close();
    }
}
