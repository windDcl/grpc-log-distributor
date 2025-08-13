package com.example.logdistributor.api.grpc.test;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicLong;

public class GRPCLogStressTester {

    private static final Logger log = LoggerFactory.getLogger(GRPCLogStressTester.class);
    private final int totalLogs;           // 总日志数
    private final int threadCount;         // 并发线程数
    private final int qpsLimitPerThread;   // 每线程发送速率（EPS）
    private final BlockingQueue<LogTask> taskQueue;
    private final AtomicLong sent = new AtomicLong();
    private final AtomicLong failed = new AtomicLong();

    public GRPCLogStressTester(BlockingQueue<LogTask> taskQueue, int totalLogs, int threadCount, int qpsLimitPerThread) {
        this.taskQueue = taskQueue;
        this.totalLogs = totalLogs;
        this.threadCount = threadCount;
        this.qpsLimitPerThread = qpsLimitPerThread;
    }

    public void start() throws InterruptedException {
        ExecutorService pool = Executors.newFixedThreadPool(threadCount);
        CountDownLatch latch = new CountDownLatch(threadCount);
        long startTime = System.nanoTime();

        int logsPerThread = totalLogs / threadCount;

        for (int t = 0; t < threadCount; t++) {
            pool.submit(() -> {
                try {
                    for (int i = 0; i < logsPerThread; i++) {
                        String ip = "192.168.1." + (i % 255);
                        String json = String.format("{\"ip\": \"%s\", \"event\": \"test_event_%d\"}", ip, i);
//                        boolean offered = taskQueue.offer(new LogTask(ip, json), 100, TimeUnit.MILLISECONDS);
//                        if (offered) {
//                            sent.incrementAndGet();
//                        } else {
//                            failed.incrementAndGet();
//                        }
                        taskQueue.put(new LogTask(ip, json));  // ✅ 阻塞直到可以放入
                        sent.incrementAndGet();
                        if (qpsLimitPerThread > 0) {
                            Thread.sleep(1000L / qpsLimitPerThread); // 简单速率控制
                        }
                    }
                } catch (Exception e) {
                    e.printStackTrace();
                } finally {
                    latch.countDown();
                }
            });
        }

        latch.await(); // 所有线程完成
        long duration = System.nanoTime() - startTime;
        double seconds = duration / 1e9;

        log.info("==== 压力测试结果 ====");
        log.info("总发送任务数: {}", totalLogs);
        log.info("成功写入队列: {}", sent.get());
        log.info("失败/被阻塞: {}", failed.get());
        log.info("总耗时: {} 秒", String.format("%.2f", seconds));
        log.info("实际 EPS: {} 条/秒", String.format("%.0f", sent.get() / seconds));

        pool.shutdown();
    }
}
