package com.example.logdistributor.api.grpc.test;

import com.example.logdistributor.api.grpc.GrpcLogClient;

import java.util.concurrent.ConcurrentHashMap;

public class GrpcClientManager {

    private static final ConcurrentHashMap<String, GrpcLogClient> clientMap = new ConcurrentHashMap<>();

    public static GrpcLogClient getClient(String host, int port) {
        String key = host + ":" + port;
        return clientMap.computeIfAbsent(key, k -> new GrpcLogClient(host, port));
    }

    // 可选：优雅关闭所有 channel
    public static void shutdownAll() {
        clientMap.values().forEach(GrpcLogClient::shutdown);
    }
}
