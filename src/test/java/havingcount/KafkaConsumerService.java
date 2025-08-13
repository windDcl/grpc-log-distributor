package havingcount;

import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.serialization.StringDeserializer;
import java.util.*;
import java.time.Duration;

public class KafkaConsumerService {
    private KafkaConsumer<String, String> consumer;
    private RuleManager ruleManager;

    public KafkaConsumerService(String topic, String groupId, RuleManager ruleManager) {
        Properties props = new Properties();
        props.put("bootstrap.servers", "10.211.55.4:9092,10.211.55.6:9092,10.211.55.7:9092");
        props.put("group.id", groupId);
        props.put("key.deserializer", StringDeserializer.class.getName());
        props.put("value.deserializer", StringDeserializer.class.getName());

        this.consumer = new KafkaConsumer<>(props);
        this.consumer.subscribe(Collections.singletonList(topic));
        this.ruleManager = ruleManager;
    }

    public void consume() {
        while (true) {
            ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));
            for (ConsumerRecord<String, String> record : records) {
                // 解析日志事件
                LogEvent logEvent = LogEvent.fromJson(record.value());
                if (logEvent == null){
                    continue;
                }
                // 查询规则并处理
                Rule rule = ruleManager.getRule(logEvent.getRuleId());
                rule.getTimeWindow().addEvent(logEvent);
                System.out.println("----------"+rule.getTimeWindow().getEventCount());
                rule.getAggregationService().aggregate(logEvent);
            }
        }
    }
}
