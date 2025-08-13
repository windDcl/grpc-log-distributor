package com.example.logdistributor.api.grpc;

import com.example.logdistributor.api.grpc.LogProto.LogRequest;
import com.example.logdistributor.api.grpc.LogProto.LogResponse;
import com.example.logdistributor.api.grpc.LogProto.StreamLogRequest;
import com.example.logdistributor.api.grpc.LogProto.StreamLogResponse;
import com.example.logdistributor.api.grpc.LogServiceGrpc;
import com.google.common.util.concurrent.*;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.stub.StreamObserver;

import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.CompletableFuture;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class GrpcLogClient {
    private static final Logger log = LoggerFactory.getLogger(GrpcLogClient.class);

    private static final Semaphore SEMAPHORE = new Semaphore(1000); // 最大并发异步请求数
    private static final AtomicLong successCount = new AtomicLong(0);
    private static final AtomicLong failCount = new AtomicLong(0);
    private static final LongAdder sendCount = new LongAdder();
    private static volatile long lastPrintTime = System.currentTimeMillis();
    private static volatile long lastSendCount = 0;

    private final ManagedChannel channel;
    private final LogServiceGrpc.LogServiceFutureStub futureStub;
    private final LogServiceGrpc.LogServiceStub asyncStub;
    private final ListeningExecutorService callbackExecutor;
    private final BlockingQueue<StreamLogRequest> streamQueue = new LinkedBlockingQueue<>();
    private volatile StreamObserver<StreamLogRequest> streamObserver;
    private volatile boolean streamActive = false;

    public GrpcLogClient(String host, int port) {
        this.channel = ManagedChannelBuilder.forAddress(host, port)
                .usePlaintext()
                .keepAliveTime(10, TimeUnit.SECONDS)
                .keepAliveTimeout(5, TimeUnit.SECONDS)
                .build();
        this.futureStub = LogServiceGrpc.newFutureStub(channel);
        this.asyncStub = LogServiceGrpc.newStub(channel);
        this.callbackExecutor = MoreExecutors.listeningDecorator(Executors.newCachedThreadPool());
        
        // 启动流式处理线程
        startStreamProcessor();
    }

    private void startStreamProcessor() {
        Thread streamThread = new Thread(() -> {
            while (!Thread.currentThread().isInterrupted()) {
                try {
                    if (!streamActive) {
                        initializeStream();
                    }
                    
                    // 批量处理队列中的消息
                    StreamLogRequest request = streamQueue.take();
                    if (streamObserver != null) {
                        streamObserver.onNext(request);
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                } catch (Exception e) {
                    log.error("Stream processing error: ", e);
                    streamActive = false;
                }
            }
        }, "StreamProcessor");
        streamThread.setDaemon(true);
        streamThread.start();
    }

    private void initializeStream() {
        // 这里的onNext、onError等方法是异步方法，StreamObserver<StreamLogResponse>是rpc服务器回调传过来的。
        streamObserver = asyncStub.streamSendLog(new StreamObserver<StreamLogResponse>() {
            @Override
            public void onNext(StreamLogResponse response) {
                if (response.getSuccess()) {
                    successCount.addAndGet(response.getProcessedCount());
                    log.info("Stream processed {} messages successfully", response.getProcessedCount());
                } else {
                    failCount.addAndGet(response.getProcessedCount());
                    log.error("Stream processing failed: {}", response.getMessage());
                }
                printStats();
            }

            @Override
            public void onError(Throwable t) {
                log.error("Stream error: ", t);
                streamActive = false;
                failCount.incrementAndGet();
            }

            @Override
            public void onCompleted() {
                log.info("Stream completed");
                streamActive = false;
            }
        });
        streamActive = true;
    }

    public void sendLogAsync(String ip, String message) {
        sendCount.increment();
        try {
            SEMAPHORE.acquire();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            System.err.println("Thread interrupted while waiting for permit");
            return;
        }
        LogRequest request = LogRequest.newBuilder()
                .setIp(ip)
                .setMessage(message)
                .build();
        ListenableFuture<LogResponse> future = futureStub.sendLog(request);
        Futures.addCallback(future, new FutureCallback<LogResponse>() {
            @Override
            public void onSuccess(LogResponse result) {
                SEMAPHORE.release();
                if (!result.getSuccess()) {
                    failCount.incrementAndGet();
                    System.err.println("Server failed: " + result.getMessage());
                } else {
                    successCount.incrementAndGet();
                }
                printStats();
            }
            @Override
            public void onFailure(Throwable t) {
                SEMAPHORE.release();
                failCount.incrementAndGet();
                System.err.println("Failed to send log: " + t.getMessage());
                printStats();
            }
        }, callbackExecutor);
    }

    public void sendLogStream(String ip, String message) {
        sendCount.increment();
        StreamLogRequest request = StreamLogRequest.newBuilder()
                .setIp(ip)
                .setMessage(message)
                .build();
        
        try {
            streamQueue.put(request);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.error("Failed to queue stream message: ", e);
            failCount.incrementAndGet();
        }
    }

    public CompletableFuture<StreamLogResponse> sendLogStreamBatch(String ip, String message) {
        CompletableFuture<StreamLogResponse> future = new CompletableFuture<>();
        
        StreamLogRequest request = StreamLogRequest.newBuilder()
                .setIp(ip)
                .setMessage(message)
                .build();
        
        try {
            streamQueue.put(request);
            // 这里简化处理，实际可以根据需要返回更详细的结果
            future.complete(StreamLogResponse.newBuilder()
                    .setSuccess(true)
                    .setMessage("Queued for streaming")
                    .setProcessedCount(1)
                    .build());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            future.completeExceptionally(e);
        }
        
        return future;
    }

    private static void printStats() {
        long now = System.currentTimeMillis();
        if (now - lastPrintTime > 10000) {
            long total = sendCount.sum();
            long sentThisPeriod = total - lastSendCount;
            lastSendCount = total;
            lastPrintTime = now;
            System.out.println("[gRPC客户端] 成功: " + successCount.get() + ", 失败: " + failCount.get() + ", 总发送: " + total + ", 本周期发送: " + sentThisPeriod);
        }
    }

    public void shutdown() {
        if (streamObserver != null) {
            streamObserver.onCompleted();
        }
        if (channel != null && !channel.isShutdown()) {
            channel.shutdown();
        }
    }
}
