package havingcount;

import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.rocksdb.*;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.concurrent.locks.*;

public class RocksDBEventTimeCounter {

    // 配置参数
    private static final String ROCKS_DB_PATH = "./rocksdb-data";
    private static final String TOPIC = "your-topic";
    private static final String BOOTSTRAP_SERVERS = "localhost:9092";
    private static final String GROUP_ID = "rocksdb-group";

    private static final long WINDOW_SIZE_MS = 5000;    // 5秒窗口
    private static final long SLIDE_MS = 1000;          // 1秒滑动
    private static final long OUT_OF_ORDER_MS = 1000;   // 1秒乱序容忍
    private static final int BATCH_SIZE = 1000;         // 批处理大小
    private static final long BATCH_TIMEOUT_MS = 100;   // 批处理超时(毫秒)

    private RocksDB rocksDB;
    private Map<String, ColumnFamilyHandle> cfHandles = new ConcurrentHashMap<>();
    private final ReadWriteLock dbLock = new ReentrantReadWriteLock();
    private final AtomicLong maxTimestamp = new AtomicLong(Long.MIN_VALUE);
    private long lastClosedWindowEnd = Long.MIN_VALUE;
    private final BlockingQueue<Event> eventQueue = new LinkedBlockingQueue<>(10000);
    private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(2);

    public static void main(String[] args) throws Exception {
        RocksDBEventTimeCounter counter = new RocksDBEventTimeCounter();
        counter.initialize();
        counter.startProcessing();
    }

    private void initialize() throws RocksDBException {
        // 1. 初始化RocksDB
        RocksDB.loadLibrary();
        final Options options = new Options()
                .setCreateIfMissing(true)
                .setCreateMissingColumnFamilies(true)
                .setCompressionType(CompressionType.LZ4_COMPRESSION)
                .setBottommostCompressionType(CompressionType.ZSTD_COMPRESSION)
                .setMaxBackgroundJobs(4)
                .setWriteBufferSize(64 * 1024 * 1024); // 64MB写缓冲区

        // 创建默认列族
        List<ColumnFamilyDescriptor> cfDescriptors = Collections.singletonList(
                new ColumnFamilyDescriptor(RocksDB.DEFAULT_COLUMN_FAMILY)
        );
        List<ColumnFamilyHandle> handles = new ArrayList<>();
        rocksDB = RocksDB.open(options, ROCKS_DB_PATH);
        cfHandles.put("default", handles.get(0));

        // 2. 恢复状态（如果存在）
        recoverState();
    }

    private void recoverState() {
        // 从RocksDB恢复最大时间戳
        try {
            byte[] value = rocksDB.get(cfHandles.get("default"), "maxTimestamp".getBytes());
            if (value != null) {
                maxTimestamp.set(Long.parseLong(new String(value)));
            }
        } catch (RocksDBException | NumberFormatException e) {
            System.err.println("恢复状态失败: " + e.getMessage());
        }
    }

    private void startProcessing() {
        // 1. 启动Kafka消费者
        startKafkaConsumer();

        // 2. 启动批处理线程
        scheduler.scheduleWithFixedDelay(this::processBatch,
                0, BATCH_TIMEOUT_MS, TimeUnit.MILLISECONDS);

        // 3. 启动窗口处理线程
        scheduler.scheduleWithFixedDelay(this::processWindows,
                1, 1, TimeUnit.SECONDS);
    }

    private void startKafkaConsumer() {
        new Thread(() -> {
            Properties props = new Properties();
            props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
            props.put(ConsumerConfig.GROUP_ID_CONFIG, GROUP_ID);
            props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
            props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
            props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest");
            props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "true");

            KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);
            consumer.subscribe(Collections.singletonList(TOPIC));

            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));
                for (ConsumerRecord<String, String> record : records) {
                    try {
                        // 解析消息 - 格式: "a_value|timestamp"
                        String[] parts = record.value().split("\\|");
                        if (parts.length == 2) {
                            String aValue = parts[0];
                            long timestamp = Long.parseLong(parts[1]);

                            // 更新最大时间戳
                            maxTimestamp.updateAndGet(prev -> Math.max(prev, timestamp));

                            // 添加到批处理队列
                            eventQueue.put(new Event(aValue, timestamp));
                        }
                    } catch (Exception e) {
                        System.err.println("处理消息失败: " + record.value() + ", 原因: " + e.getMessage());
                    }
                }
            }
        }).start();
    }

    private void processBatch() {
        List<Event> batch = new ArrayList<>(BATCH_SIZE);
        eventQueue.drainTo(batch, BATCH_SIZE);
        if (batch.isEmpty()) return;

        // 1. 计算当前水印
        long watermark = maxTimestamp.get() - OUT_OF_ORDER_MS;

        // 2. 按窗口分组事件
        Map<Long, Map<String, Long>> windowUpdates = new HashMap<>();
        for (Event event : batch) {
            if (event.timestamp <= watermark) {
                addEventToWindows(event, windowUpdates);
            }
            // 时间戳>水印的事件会被后续批次处理
        }

        // 3. 批量更新RocksDB
        if (!windowUpdates.isEmpty()) {
            updateRocksDB(windowUpdates);
        }
    }

    private void addEventToWindows(Event event, Map<Long, Map<String, Long>> windowUpdates) {
        // 计算事件所属的所有窗口
        long windowStart = event.timestamp - WINDOW_SIZE_MS + 1;
        long firstWindow = windowStart - (windowStart % SLIDE_MS);

        for (long winStart = firstWindow; winStart <= event.timestamp; winStart += SLIDE_MS) {
            long winEnd = winStart + WINDOW_SIZE_MS;

            if (event.timestamp >= winStart && event.timestamp < winEnd) {
                // 只处理未关闭的窗口
                if (winEnd > lastClosedWindowEnd) {
                    Map<String, Long> updates = windowUpdates.computeIfAbsent(winStart, k -> new HashMap<>());
                    updates.merge(event.aValue, 1L, Long::sum);
                }
            }
        }
    }

    private void updateRocksDB(Map<Long, Map<String, Long>> windowUpdates) {
        dbLock.writeLock().lock();
        try {
            WriteBatch writeBatch = new WriteBatch();

            for (Map.Entry<Long, Map<String, Long>> entry : windowUpdates.entrySet()) {
                long winStart = entry.getKey();
                String cfName = "win_" + winStart;

                // 获取或创建列族
                ColumnFamilyHandle cfHandle = getOrCreateColumnFamily(cfName);

                // 添加更新操作
                for (Map.Entry<String, Long> countEntry : entry.getValue().entrySet()) {
                    byte[] key = countEntry.getKey().getBytes(StandardCharsets.UTF_8);
                    byte[] value = String.valueOf(countEntry.getValue()).getBytes(StandardCharsets.UTF_8);

                    // 使用merge操作实现原子增加
                    writeBatch.merge(cfHandle, key, value);
                }
            }

            // 批量写入
            rocksDB.write(new WriteOptions(), writeBatch);
            writeBatch.close();
        } catch (RocksDBException e) {
            System.err.println("批量写入失败: " + e.getMessage());
        } finally {
            dbLock.writeLock().unlock();
        }
    }

    private ColumnFamilyHandle getOrCreateColumnFamily(String cfName) throws RocksDBException {
        dbLock.writeLock().lock();
        try {
            ColumnFamilyHandle cfHandle = cfHandles.get(cfName);
            if (cfHandle == null) {
                ColumnFamilyDescriptor cfDescriptor = new ColumnFamilyDescriptor(cfName.getBytes());
                cfHandle = rocksDB.createColumnFamily(cfDescriptor);
                cfHandles.put(cfName, cfHandle);
            }
            return cfHandle;
        } finally {
            dbLock.writeLock().unlock();
        }
    }

    private void processWindows() {
        // 1. 计算当前水印
        long watermark = maxTimestamp.get() - OUT_OF_ORDER_MS;

        // 2. 确定要关闭的窗口
        long windowEndToClose = watermark - WINDOW_SIZE_MS;
        if (windowEndToClose <= lastClosedWindowEnd) {
            return; // 没有新窗口需要关闭
        }

        // 3. 获取所有需要关闭的窗口
        List<Long> windowsToClose = new ArrayList<>();
        dbLock.readLock().lock();
        try {
            for (String cfName : cfHandles.keySet()) {
                if (cfName.startsWith("win_")) {
                    long winStart = Long.parseLong(cfName.substring(4));
                    long winEnd = winStart + WINDOW_SIZE_MS;
                    if (winEnd <= windowEndToClose && winEnd > lastClosedWindowEnd) {
                        windowsToClose.add(winStart);
                    }
                }
            }
        } finally {
            dbLock.readLock().unlock();
        }

        // 按窗口结束时间排序
        Collections.sort(windowsToClose);

        // 4. 处理并关闭窗口
        for (long winStart : windowsToClose) {
            processWindow(winStart);
            lastClosedWindowEnd = winStart + WINDOW_SIZE_MS;
        }
    }

    private void processWindow(long winStart) {
        String cfName = "win_" + winStart;
        long winEnd = winStart + WINDOW_SIZE_MS;

        dbLock.writeLock().lock();
        try {
            ColumnFamilyHandle cfHandle = cfHandles.get(cfName);
            if (cfHandle == null) return;

            // 1. 读取窗口数据
            Map<String, Long> counts = new HashMap<>();
            try (RocksIterator iterator = rocksDB.newIterator(cfHandle)) {
                for (iterator.seekToFirst(); iterator.isValid(); iterator.next()) {
                    String key = new String(iterator.key(), StandardCharsets.UTF_8);
                    String value = new String(iterator.value(), StandardCharsets.UTF_8);
                    counts.put(key, Long.parseLong(value));
                }
            }

            // 2. 输出结果
            printWindowResults(winStart, winEnd, counts);

            // 3. 清理窗口
            rocksDB.dropColumnFamily(cfHandle);
            cfHandle.close();
            cfHandles.remove(cfName);

        } catch (RocksDBException e) {
            System.err.println("处理窗口失败: " + cfName + ", 原因: " + e.getMessage());
        } finally {
            dbLock.writeLock().unlock();
        }
    }

    private void printWindowResults(long start, long end, Map<String, Long> counts) {
        System.out.printf("\n=== 窗口结果 [%tT.%tL - %tT.%tL] ===%n", start, start, end, end);

        if (counts.isEmpty()) {
            System.out.println("  无数据");
            return;
        }

        // 只输出前20个结果，避免控制台刷屏
        counts.entrySet().stream()
                .sorted(Map.Entry.comparingByValue(Comparator.reverseOrder()))
                .limit(20)
                .forEach(entry ->
                        System.out.printf("  %s: %d%n", entry.getKey(), entry.getValue()));

        System.out.println("  总计: " + counts.size() + " 个键");
    }

    // 优雅关闭
    private void shutdown() {
        scheduler.shutdown();
        try {
            // 保存最大时间戳
            rocksDB.put(cfHandles.get("default"),
                    "maxTimestamp".getBytes(),
                    String.valueOf(maxTimestamp.get()).getBytes());

            // 关闭所有列族
            for (ColumnFamilyHandle handle : cfHandles.values()) {
                handle.close();
            }
            rocksDB.close();
        } catch (RocksDBException e) {
            System.err.println("关闭RocksDB失败: " + e.getMessage());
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