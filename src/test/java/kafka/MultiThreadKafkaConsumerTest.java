package kafka;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

public class MultiThreadKafkaConsumerTest {

    public static void main(String[] args) {
        String bootstrapServers = "localhost:9092";
        String groupId = "test-group";
        String topic = "test-topic";

        // 创建 KafkaConsumer
        MultiThreadKafkaConsumer multiThreadKafkaConsumer = new MultiThreadKafkaConsumer(bootstrapServers, groupId, topic);
        ExecutorService executor = Executors.newFixedThreadPool(3); // 设置线程池大小

        // 启动多个线程消费
        for (int i = 0; i < 3; i++) {
            executor.submit(new ConsumerTask(multiThreadKafkaConsumer.getConsumer(), "Thread-" + (i + 1)));
        }
    }
}

