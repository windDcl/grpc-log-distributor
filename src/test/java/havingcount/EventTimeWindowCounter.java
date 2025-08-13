package havingcount;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.locks.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.serialization.StringDeserializer;

public class EventTimeWindowCounter {

    // 配置信息
    private static final String TOPIC = "dcl-test";
    private static final String BOOTSTRAP_SERVERS = "localhost:9092";
    private static final String GROUP_ID = "event-time-group";
    private static final long WINDOW_SIZE_MS = 5000; // 5秒窗口
    private static final long SLIDE_MS = 1000;       // 1秒滑动
    private static final long OUT_OF_ORDER_MS = 1000; // 1秒乱序容忍

    public static void main(String[] args) {
        EventTimeProcessor processor = new EventTimeProcessor();
        startKafkaConsumer(processor);
    }

    private static void startKafkaConsumer(EventTimeProcessor processor) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, GROUP_ID);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest");

        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);
        consumer.subscribe(Collections.singletonList(TOPIC));

        new Thread(() -> {
            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));
                for (ConsumerRecord<String, String> record : records) {
                    // 解析消息 - 假设消息格式为 "a_value|timestamp"
                    String[] parts = record.value().split("\\|");
                    if (parts.length == 2) {
                        try {
                            String aValue = parts[0];
                            long timestamp = Long.parseLong(parts[1]);
                            processor.processEvent(aValue, timestamp);
                        } catch (NumberFormatException e) {
                            System.err.println("Invalid message format: " + record.value());
                        }
                    }
                }
            }
        }).start();
    }

    static class EventTimeProcessor {
        // 事件队列（按时间戳排序）
        private final PriorityQueue<Event> eventQueue = new PriorityQueue<>(
                Comparator.comparingLong(e -> e.timestamp)
        );

        // 窗口桶存储：Map<窗口开始时间, Map<分组键, 计数>>
        private final Map<Long, Map<String, Long>> windowBuckets = new ConcurrentHashMap<>();

        // 当前最大时间戳（用于水印计算）
        private long maxTimestamp = Long.MIN_VALUE;
        private final ReadWriteLock lock = new ReentrantReadWriteLock();

        // 已关闭窗口的结束时间（用于清理）
        private long lastClosedWindow = Long.MIN_VALUE;

        public void processEvent(String aValue, long timestamp) {
            lock.writeLock().lock();
            try {
                // 1. 更新最大时间戳
                maxTimestamp = Math.max(maxTimestamp, timestamp);

                // 2. 计算当前水印（允许1秒乱序）
                long watermark = maxTimestamp - OUT_OF_ORDER_MS;

                // 3. 将事件添加到队列
                eventQueue.add(new Event(aValue, timestamp));

                // 4. 处理所有时间戳 <= 水印的事件
                processEventsUpToWatermark(watermark);

                // 5. 清理过期窗口
                cleanupExpiredWindows(watermark);
            } finally {
                lock.writeLock().unlock();
            }
        }

        private void processEventsUpToWatermark(long watermark) {
            while (!eventQueue.isEmpty() && eventQueue.peek().timestamp <= watermark) {
                Event event = eventQueue.poll();
                addToWindowBuckets(event);
            }
        }

        private void addToWindowBuckets(Event event) {
            // 计算事件所属的所有窗口（5秒窗口，1秒滑动）
            long windowStart = event.timestamp - WINDOW_SIZE_MS + 1;
            long firstWindow = windowStart - (windowStart % SLIDE_MS);

            // 遍历所有包含此事件的窗口
            for (long winStart = firstWindow; winStart <= event.timestamp; winStart += SLIDE_MS) {
                long winEnd = winStart + WINDOW_SIZE_MS;

                // 只处理事件时间在窗口内的情况
                if (event.timestamp >= winStart && event.timestamp < winEnd) {
                    windowBuckets.computeIfAbsent(winStart, k -> new ConcurrentHashMap<>())
                            .merge(event.aValue, 1L, Long::sum);
                }
            }
        }

        private void cleanupExpiredWindows(long watermark) {
            // 计算当前可以关闭的窗口（窗口结束时间 <= 水印）
            long windowEndToClose = watermark - WINDOW_SIZE_MS;

            // 找到所有需要关闭的窗口（结束时间 <= windowEndToClose）
            List<Long> windowsToClose = new ArrayList<>();
            for (long winStart : windowBuckets.keySet()) {
                long winEnd = winStart + WINDOW_SIZE_MS;
                if (winEnd <= windowEndToClose && winEnd > lastClosedWindow) {
                    windowsToClose.add(winStart);
                }
            }

            // 按窗口结束时间排序
            Collections.sort(windowsToClose);

            // 处理并关闭窗口
            for (long winStart : windowsToClose) {
                long winEnd = winStart + WINDOW_SIZE_MS;
                Map<String, Long> counts = windowBuckets.remove(winStart);

                if (counts != null && !counts.isEmpty()) {
                    printWindowResults(winStart, winEnd, counts);
                }
                lastClosedWindow = Math.max(lastClosedWindow, winEnd);
            }
        }

        private void printWindowResults(long start, long end, Map<String, Long> counts) {
            System.out.printf("\n=== 窗口结果 [%tT.%tL - %tT.%tL] ===%n",
                    start, start, end, end);

            counts.entrySet().stream()
                    .sorted(Map.Entry.comparingByValue(Comparator.reverseOrder()))
                    .forEach(entry ->
                            System.out.printf("  %s: %d%n", entry.getKey(), entry.getValue()));
        }
    }

    static class Event {
        final String aValue;
        final long timestamp;

        Event(String aValue, long timestamp) {
            this.aValue = aValue;
            this.timestamp = timestamp;
        }
    }
}