package com.example.logdistributor.api.grpc.test;

import com.example.logdistributor.api.grpc.LogProto.StreamLogRequest;
import com.example.logdistributor.api.grpc.LogProto.StreamLogResponse;
import com.example.logdistributor.api.grpc.LogServiceGrpc;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.stub.StreamObserver;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

public class TimeOrderTestClient {
    private final ManagedChannel channel;
    private final LogServiceGrpc.LogServiceStub asyncStub;

    public TimeOrderTestClient(String host, int port) {
        this.channel = ManagedChannelBuilder.forAddress(host, port)
                .usePlaintext()
                .build();
        this.asyncStub = LogServiceGrpc.newStub(channel);
    }

    public void testTimeOrdering() throws InterruptedException {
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
            long baseTime = System.currentTimeMillis();
            
            // 发送乱序的消息
            System.out.println("开始发送乱序消息...");
            
            // 消息1: 正常时间
            sendMessage(requestObserver, "192.168.1.1", "message-1", baseTime);
            Thread.sleep(100);
            
            // 消息2: 延迟2秒的消息（应该被丢弃）
            sendMessage(requestObserver, "192.168.1.2", "message-2", baseTime - 7000);
            Thread.sleep(100);
            
            // 消息3: 正常时间
            sendMessage(requestObserver, "192.168.1.3", "message-3", baseTime + 1000);
            Thread.sleep(100);
            
            // 消息4: 延迟1秒的消息（应该被接受）
            sendMessage(requestObserver, "192.168.1.4", "message-4", baseTime - 3000);
            Thread.sleep(100);
            
            // 消息5: 正常时间
            sendMessage(requestObserver, "192.168.1.5", "message-5", baseTime + 2000);
            Thread.sleep(100);
            
            // 消息6: 延迟6秒的消息（应该被丢弃）
            sendMessage(requestObserver, "192.168.1.6", "message-6", baseTime - 8000);
            Thread.sleep(100);
            
            // 消息7: 正常时间
            sendMessage(requestObserver, "192.168.1.7", "message-7", baseTime + 3000);
            
            // 完成流
            requestObserver.onCompleted();
            
            // 等待响应
            latch.await(15, TimeUnit.SECONDS);
            
        } catch (Exception e) {
            requestObserver.onError(e);
        }
    }
    
    private void sendMessage(StreamObserver<StreamLogRequest> requestObserver, String ip, String messageId, long sendTs) {
        StreamLogRequest request = StreamLogRequest.newBuilder()
                .setIp(ip)
                .setMessage("{\"ruleId\":\"" + messageId + "\",\"log\":\"test log " + messageId + "\",\"sendTs\":" + sendTs + "}")
                .build();
        
        System.out.println("发送消息: " + messageId + ", IP: " + ip + ", sendTs: " + sendTs);
        requestObserver.onNext(request);
    }

    public void shutdown() {
        if (channel != null && !channel.isShutdown()) {
            channel.shutdown();
        }
    }

    public static void main(String[] args) throws InterruptedException {
        TimeOrderTestClient client = new TimeOrderTestClient("localhost", 50051);
        
        System.out.println("开始测试时间排序功能...");
        System.out.println("预期结果:");
        System.out.println("- message-1, message-3, message-5, message-7 应该被处理");
        System.out.println("- message-2, message-6 应该被丢弃（超出5秒容忍范围）");
        System.out.println("- message-4 应该被处理（在5秒容忍范围内）");
        System.out.println();
        
        client.testTimeOrdering();
        
        Thread.sleep(3000); // 等待水位线推进
        client.shutdown();
        System.out.println("测试完成");
    }
} 