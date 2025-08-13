package kafka;

import org.apache.flink.api.common.eventtime.SerializableTimestampAssigner;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.timestamps.AscendingTimestampExtractor;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaConsumer;
import org.apache.flink.streaming.api.watermark.Watermark;

import java.time.Duration;
import java.util.Properties;

public class FlinkConsumeKafkaOrder {

    public static void main(String[] args) throws Exception {

        // 1. 创建流执行环境
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        // 2. Kafka 配置
        String kafkaBootstrapServers = "10.211.55.4:9092,10.211.55.6:9092,10.211.55.7:9092";
        String kafkaTopic = "event-topic";

        Properties kafkaProps = new Properties();
        kafkaProps.put("bootstrap.servers", kafkaBootstrapServers);
        kafkaProps.put("group.id", "flink-consumer-group");

        KafkaSource<String> source = KafkaSource.<String>builder()
                .setBootstrapServers("10.211.55.4:9092")
                .setTopics("event-topic")
                .setGroupId("flink-event-counter")
                .setStartingOffsets(OffsetsInitializer.earliest()) // 从最新位置开始
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        DataStream<String> kafkaStream = env.fromSource(
                source,
                WatermarkStrategy.<String>forBoundedOutOfOrderness(Duration.ofSeconds(0))
                .withTimestampAssigner((SerializableTimestampAssigner<String>)
                        (event, recordTimestamp) -> {
                            String timestampStr = event.split(",")[1].split(":")[1].replace("}", "").trim();
                            return Long.parseLong(timestampStr);

                        }),
                "Kafka Source"
        );



        // 5. 从 Kafka 读取数据流
        // 6. 处理数据流 - 这里只是打印消息
        SingleOutputStreamOperator<Tuple2<Long, String>> processedStream = kafkaStream
                .map(new MapFunction<String, Tuple2<Long, String>>() {
                    @Override
                    public Tuple2<Long, String> map(String value) throws Exception {
                        // 假设数据格式为 {"event_name": "event0", "timestamp": 1633045800000}
                        String[] fields = value.split(",");
                        String eventName = fields[0].split(":")[1].replace("\"", "").trim();
                        String timestampStr = fields[1].split(":")[1].replace("}", "").trim();
                        long timestamp = Long.parseLong(timestampStr);
                        return new Tuple2<>(timestamp, eventName);
                    }
                })
                .assignTimestampsAndWatermarks(WatermarkStrategy
                        .<Tuple2<Long, String>>forBoundedOutOfOrderness(Duration.ofSeconds(5))
                        .withTimestampAssigner((element, recordTimestamp) -> element.f0)
                );

        // 7. 打印数据流，按照事件时间顺序
        processedStream
                .print();

        // 8. 执行 Flink 作业
        env.execute("Kafka Flink Consumer with Watermarks");
    }
}
