package com.example.logdistributor.api.grpc.test;

import com.example.logdistributor.api.grpc.GrpcLogClient;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;

public class MultiThreadDistributor {

    private final ObjectMapper objectMapper = new ObjectMapper();
    private final Map<String, String> ipRouteMap = new HashMap<>();
    private final BlockingQueue<LogTask> taskQueue = new LinkedBlockingQueue<>(10000);
    private final ExecutorService threadPool = Executors.newFixedThreadPool(16);

    private final List<String> mockLogs = Arrays.asList(
            "{\"ip\": \"192.168.1.10\", \"event\": \"login_failure\", \"user\": \"admin\"}",
            "{\"ip\": \"10.0.0.5\", \"event\": \"file_upload\", \"user\": \"alice\"}",
            "{\"ip\": \"172.16.0.1\", \"event\": \"unauthorized\", \"user\": \"guest\"}"
    );

    public MultiThreadDistributor() {
        ipRouteMap.put("192.168.1.", "127.0.0.1:50051");
        ipRouteMap.put("10.0.0.", "127.0.0.1:50051");
        ipRouteMap.put("172.16.", "127.0.0.1:50051");
    }

    public void start() throws Exception {
        startWorkers();
//
//        for (int i = 0; i < 100000; i++) {
//            String ip = "192.168.1." + (i % 255);
//            String json = String.format("{\"ip\": \"%s\", \"event\": \"test_event_%d\"}", ip, i);
//            taskQueue.put(new LogTask(ip, json));
//        }
//
//        System.out.println("Mock logs pushed: " + mockLogs.size());

        // ✅ 启动压测
        GRPCLogStressTester tester = new GRPCLogStressTester(taskQueue, 32000, 32, 0); // 32线程，无速率限制
        tester.start();
    }

    private void startWorkers() {
        for (int i = 0; i < 16; i++) {
            threadPool.submit(() -> {
                while (true) {
                    try {
                        LogTask task = taskQueue.take();
                        String target = routeByIp(task.ip);
                        if (target == null) {
                            System.err.println("No route for IP: " + task.ip);
                            continue;
                        }

                        String[] parts = target.split(":");
                        GrpcLogClient client = GrpcClientManager.getClient(parts[0], Integer.parseInt(parts[1]));
                        client.sendLogAsync(task.ip, task.json);  // ✅ 异步发送
                    } catch (Exception e) {
                        e.printStackTrace();
                    }
                }
            });
        }
    }

    private String routeByIp(String ip) {
        for (Map.Entry<String, String> entry : ipRouteMap.entrySet()) {
            if (ip.startsWith(entry.getKey())) {
                return entry.getValue();
            }
        }
        return null;
    }

    public static void main(String[] args) throws Exception {
        new MultiThreadDistributor().start();
    }
}
