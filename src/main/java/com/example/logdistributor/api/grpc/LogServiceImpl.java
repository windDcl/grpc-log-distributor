package com.example.logdistributor.api.grpc;

import com.example.logdistributor.api.grpc.LogProto.LogRequest;
import com.example.logdistributor.api.grpc.LogProto.LogResponse;
import com.example.logdistributor.api.grpc.LogProto.StreamLogRequest;
import com.example.logdistributor.api.grpc.LogProto.StreamLogResponse;
//import com.example.logdistributor.api.grpc.LogProto.LogServiceGrpc;
import com.example.logdistributor.api.grpc.LogServiceGrpc;
import io.grpc.stub.StreamObserver;

import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.*;
import java.util.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class LogServiceImpl extends LogServiceGrpc.LogServiceImplBase {
    private static final AtomicLong sent = new AtomicLong();
    private static final AtomicLong delaySum = new AtomicLong(0);
    private static final AtomicLong delayMax = new AtomicLong(Long.MIN_VALUE);
    private static final AtomicLong delayMin = new AtomicLong(Long.MAX_VALUE);
    private static final AtomicLong delayCount = new AtomicLong(0);
    private static volatile long lastDelayPrintTime = System.currentTimeMillis();
    private static final Logger log = LoggerFactory.getLogger(LogServiceImpl.class);
    
    // 时间排序相关
    private static final long MAX_OUT_OF_ORDER_DELAY_MS = 5000; // 5秒乱序容忍
    private static final long WATERMARK_INTERVAL_MS = 1000; // 水位线更新间隔
    private static volatile long currentWatermark = 0; // 当前水位线时间
    private static final PriorityQueue<LogMessage> messageQueue = new PriorityQueue<>(
        Comparator.comparingLong(LogMessage::getSendTs)
    );
    private static final ScheduledExecutorService watermarkScheduler = Executors.newSingleThreadScheduledExecutor();
    private static final Object queueLock = new Object();
    
    // 统计信息
    private static final AtomicLong totalReceived = new AtomicLong(0);
    private static final AtomicLong totalProcessed = new AtomicLong(0);
    private static final AtomicLong outOfOrderDropped = new AtomicLong(0);
    private static final AtomicLong watermarkAdvances = new AtomicLong(0);

    static {
        // 启动水位线更新任务
        watermarkScheduler.scheduleAtFixedRate(() -> {
            long now = System.currentTimeMillis();
            long newWatermark = now - MAX_OUT_OF_ORDER_DELAY_MS;
            
            synchronized (queueLock) {
                if (newWatermark > currentWatermark) {
                    currentWatermark = newWatermark;
                    watermarkAdvances.incrementAndGet();
                    
                    // 处理水位线推进后的消息
                    processMessagesUpToWatermark();
                }
            }
        }, 0, WATERMARK_INTERVAL_MS, TimeUnit.MILLISECONDS);
    }

    // 日志消息包装类
    private static class LogMessage {
        private final long sendTs;
        private final String ip;
        private final String message;
        private final long receiveTime;
        private final boolean isStreamMessage;

        public LogMessage(long sendTs, String ip, String message, long receiveTime, boolean isStreamMessage) {
            this.sendTs = sendTs;
            this.ip = ip;
            this.message = message;
            this.receiveTime = receiveTime;
            this.isStreamMessage = isStreamMessage;
        }

        public long getSendTs() { return sendTs; }
        public String getIp() { return ip; }
        public String getMessage() { return message; }
        public long getReceiveTime() { return receiveTime; }
        public boolean isStreamMessage() { return isStreamMessage; }
    }

    private static void processMessagesUpToWatermark() {
        List<LogMessage> toProcess = new ArrayList<>();
        
        while (!messageQueue.isEmpty() && messageQueue.peek().getSendTs() <= currentWatermark) {
            toProcess.add(messageQueue.poll());
        }
        
        for (LogMessage msg : toProcess) {
            processLogMessage(msg);
        }
        
        if (!toProcess.isEmpty()) {
            log.debug("水位线推进处理了 {} 条消息，当前水位线: {}", toProcess.size(), currentWatermark);
        }
    }

    private static void processLogMessage(LogMessage msg) {
        totalProcessed.incrementAndGet();
        sent.incrementAndGet();
        
        System.out.println((msg.isStreamMessage() ? "Stream " : "") + "Processed log from IP: " + msg.getIp());
        System.out.println("Message: " + msg.getMessage());
        System.out.println("Current processed counts: " + totalProcessed.get());
        
        try {
            String messageContent = msg.getMessage();
            long now = System.currentTimeMillis();
            
            // 计算端到端延迟
            long delay = now - msg.getSendTs();
            if (delay > 0) {
                delaySum.addAndGet(delay);
                delayCount.incrementAndGet();
                delayMax.updateAndGet(x -> Math.max(x, delay));
                delayMin.updateAndGet(x -> Math.min(x, delay));
            }
        } catch (Exception e) {
            log.error("处理日志消息时出错: ", e);
        }
        
        // 更新总接受数量
        GrpcLogServer.recvCount.incrementAndGet();
        
        // 每处理1000条消息打印一次统计信息
        if (totalProcessed.get() % 1000 == 0) {
            printDelayStats();
            log.info("[gRPC服务端] 已处理: {}, 总接收: {}, 乱序丢弃: {}, 水位线推进: {}", 
                    totalProcessed.get(), totalReceived.get(), outOfOrderDropped.get(), watermarkAdvances.get());
        }
    }

    private static void enqueueMessage(long sendTs, String ip, String message, boolean isStreamMessage) {
        long now = System.currentTimeMillis();
        totalReceived.incrementAndGet();
        
        // 检查是否超出乱序容忍范围
        if (sendTs < now - MAX_OUT_OF_ORDER_DELAY_MS) {
            outOfOrderDropped.incrementAndGet();
            log.warn("丢弃过期消息，sendTs: {}, 当前时间: {}, 延迟: {}ms", 
                    sendTs, now, now - sendTs);
            return;
        }
        
        LogMessage logMessage = new LogMessage(sendTs, ip, message, now, isStreamMessage);
        
        synchronized (queueLock) {
            messageQueue.offer(logMessage);
            
            // 如果消息时间戳小于等于当前水位线，立即处理
            if (sendTs <= currentWatermark) {
                processMessagesUpToWatermark();
            }
        }
    }

    @Override
    public void sendLog(LogRequest request, StreamObserver<LogResponse> responseObserver) {
        try {
            String msg = request.getMessage();
            long sendTs = extractSendTs(msg);
            
            if (sendTs > 0) {
                enqueueMessage(sendTs, request.getIp(), msg, false);
            } else {
                // 如果没有时间戳，直接处理
                processLogMessage(new LogMessage(System.currentTimeMillis(), request.getIp(), msg, System.currentTimeMillis(), false));
            }
        } catch (Exception e) {
            log.error("处理一元RPC消息时出错: ", e);
        }
        
        LogResponse response = LogResponse.newBuilder()
                .setSuccess(true)
                .setMessage("Log received OK")
                .build();

        responseObserver.onNext(response);
        responseObserver.onCompleted();
    }

    @Override
    public StreamObserver<StreamLogRequest> streamSendLog(StreamObserver<StreamLogResponse> responseObserver) {
        return new StreamObserver<StreamLogRequest>() {
            private long processedCount = 0;
            private final long startTime = System.currentTimeMillis();

            @Override
            public void onNext(StreamLogRequest request) {
                try {
                    String msg = request.getMessage();
                    long sendTs = extractSendTs(msg);
                    
                    if (sendTs > 0) {
                        enqueueMessage(sendTs, request.getIp(), msg, true);
                    } else {
                        // 如果没有时间戳，直接处理
                        processLogMessage(new LogMessage(System.currentTimeMillis(), request.getIp(), msg, System.currentTimeMillis(), true));
                    }
                    
                    processedCount++;
                } catch (Exception e) {
                    log.error("处理流式消息时出错: ", e);
                }
            }

            @Override
            public void onError(Throwable t) {
                log.error("Stream error: ", t);
                responseObserver.onError(t);
            }

            @Override
            public void onCompleted() {
                long duration = System.currentTimeMillis() - startTime;
                log.info("[gRPC流式服务端] 流结束，总共处理 {} 条消息，耗时 {} ms", processedCount, duration);
                
                StreamLogResponse response = StreamLogResponse.newBuilder()
                        .setSuccess(true)
                        .setMessage("Stream processing completed")
                        .setProcessedCount(processedCount)
                        .build();
                
                responseObserver.onNext(response);
                responseObserver.onCompleted();
            }
        };
    }

    private static long extractSendTs(String message) {
        try {
            int idx = message.lastIndexOf("\"sendTs\":");
            if (idx != -1) {
                int start = idx + 9;
                int end = message.indexOf('}', start);
                if (end == -1) end = message.length();
                String tsStr = message.substring(start, end).replaceAll("[^0-9]", "");
                return Long.parseLong(tsStr);
            }
        } catch (Exception e) {
            log.debug("解析sendTs失败: {}", e.getMessage());
        }
        return -1;
    }

    private static void printDelayStats() {
        long now = System.currentTimeMillis();
        if (now - lastDelayPrintTime > 10000) {
            long count = delayCount.getAndSet(0);
            long sum = delaySum.getAndSet(0);
            long max = delayMax.getAndSet(Long.MIN_VALUE);
            long min = delayMin.getAndSet(Long.MAX_VALUE);
            if (count > 0) {
                log.info("[gRPC服务端] 10秒内端到端延迟(ms): avg={}, max={}, min={}, count={}", 
                        (sum / count), max, min, count);
            }
            lastDelayPrintTime = now;
        }
    }
    
    // 关闭时清理资源
    public static void shutdown() {
        watermarkScheduler.shutdown();
        try {
            if (!watermarkScheduler.awaitTermination(5, TimeUnit.SECONDS)) {
                watermarkScheduler.shutdownNow();
            }
        } catch (InterruptedException e) {
            watermarkScheduler.shutdownNow();
        }
    }
}
