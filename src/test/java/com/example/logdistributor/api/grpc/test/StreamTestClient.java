package com.example.logdistributor.api.grpc.test;

import com.example.logdistributor.api.grpc.LogProto.StreamLogRequest;
import com.example.logdistributor.api.grpc.LogProto.StreamLogResponse;
import com.example.logdistributor.api.grpc.LogServiceGrpc;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.stub.StreamObserver;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

public class StreamTestClient {
    private final ManagedChannel channel;
    private final LogServiceGrpc.LogServiceStub asyncStub;

    public StreamTestClient(String host, int port) {
        this.channel = ManagedChannelBuilder.forAddress(host, port)
                .usePlaintext()
                .build();
        this.asyncStub = LogServiceGrpc.newStub(channel);
    }

    public void testStreamSendLog() throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(1);
        
        StreamObserver<StreamLogResponse> responseObserver = new StreamObserver<StreamLogResponse>() {
            @Override
            public void onNext(StreamLogResponse response) {
                System.out.println("收到服务端响应: " + response.getMessage() + ", 处理数量: " + response.getProcessedCount());
            }

            @Override
            public void onError(Throwable t) {
                System.err.println("流式发送错误: " + t.getMessage());
                latch.countDown();
            }

            @Override
            public void onCompleted() {
                System.out.println("流式发送完成");
                latch.countDown();
            }
        };

        StreamObserver<StreamLogRequest> requestObserver = asyncStub.streamSendLog(responseObserver);

        try {
            // 发送一些测试消息
            for (int i = 0; i < 5; i++) {
                StreamLogRequest request = StreamLogRequest.newBuilder()
                        .setIp("192.168.1." + (i + 1))
                        .setMessage("{\"ruleId\":\"test-rule-" + i + "\",\"log\":\"test log message " + i + "\",\"sendTs\":" + System.currentTimeMillis() + "}")
                        .build();
                
                System.out.println("发送消息 " + (i + 1) + ": " + request.getMessage());
                requestObserver.onNext(request);
                
                Thread.sleep(100); // 模拟一些延迟
            }
            
            // 完成流
            requestObserver.onCompleted();
            
            // 等待响应
            latch.await(10, TimeUnit.SECONDS);
            
        } catch (Exception e) {
            requestObserver.onError(e);
        }
    }

    public void shutdown() {
        if (channel != null && !channel.isShutdown()) {
            channel.shutdown();
        }
    }

    public static void main(String[] args) throws InterruptedException {
        StreamTestClient client = new StreamTestClient("localhost", 50051);
        
        System.out.println("开始测试流式gRPC...");
        client.testStreamSendLog();
        
        Thread.sleep(2000); // 等待一下确保所有消息都被处理
        client.shutdown();
        System.out.println("测试完成");
    }
} 