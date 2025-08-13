package com.example.logdistributor.api.grpc.test;

public class LogTask {
    public final String ip;
    public final String json;

    public LogTask(String ip, String json) {
        this.ip = ip;
        this.json = json;
    }
}
