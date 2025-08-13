package kafka;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;

public class ConsumerTask implements Runnable {
    private final KafkaConsumer<String, String> consumer;
    private final String threadName;

    public ConsumerTask(KafkaConsumer<String, String> consumer, String threadName) {
        this.consumer = consumer;
        this.threadName = threadName;
    }

    @Override
    public void run() {
        while (true) {
            ConsumerRecords<String, String> records = consumer.poll(1000);
            for (ConsumerRecord<String, String> record : records) {
                System.out.println(threadName + " - Partition: " + record.partition() +
                        ", Offset: " + record.offset() + ", Message: " + record.value());
            }
            consumer.commitAsync(); // 手动提交偏移量
        }
    }
}
