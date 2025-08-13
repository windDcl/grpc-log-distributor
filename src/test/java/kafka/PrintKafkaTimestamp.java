package kafka;

import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.util.Properties;

public class PrintKafkaTimestamp {
    public static void main(String[] args) {
        Properties props = new Properties();
        props.put("bootstrap.servers", "10.211.55.4:9092,10.211.55.6:9092,10.211.55.7:9092");
        props.put("group.id", "my-group");
        props.put("key.deserializer", StringDeserializer.class.getName());
        props.put("value.deserializer", StringDeserializer.class.getName());

        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);
        consumer.subscribe(java.util.Collections.singletonList("event-topic"));

        while (true) {
            consumer.poll(1000).forEach(record -> {
                long timestamp = record.timestamp();
                System.out.println("Message Timestamp: " + timestamp);
                System.out.println("Message Value: " + record.value());
            });
        }
    }
}

