package com.example.logdistributor.api.grpc;

import io.grpc.Server;
import io.grpc.ServerBuilder;

import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

public class GrpcLogServer {
    public static final AtomicLong recvCount = new AtomicLong(0);
    private static final LongAdder epsAdder = new LongAdder();
    private static volatile long lastPrintTime = System.currentTimeMillis();
    private static volatile long lastRecvCount = 0;

    public void start(int port) throws Exception {
        Server server = ServerBuilder.forPort(port)
                .addService(new LogServiceImpl())
                .build()
                .start();
        // 启动统计线程
//        new Thread(() -> {
//            while (true) {
//                try { Thread.sleep(10000); } catch (InterruptedException e) { break; }
//                long now = System.currentTimeMillis();
//                long total = recvCount.get();
//                long eps = (total - lastRecvCount) / 10;
//                lastRecvCount = total;
//                lastPrintTime = now;
//                System.out.println("[gRPC服务端] 总接收: " + total + ", 10秒平均EPS: " + eps);
//            }
//        }, "GrpcServerStats").start();
        System.out.println("Log gRPC Server started at port " + port);
        Runtime.getRuntime().addShutdownHook(new Thread(server::shutdown));
        server.awaitTermination();
    }

    public static void main(String[] args) throws Exception {
        new GrpcLogServer().start(50051);
    }
}
