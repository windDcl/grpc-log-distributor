#!/bin/bash

JAR=target/grpc-log-distributor-1.0.0.jar
JAVA=java

start_server() {
  nohup $JAVA -cp $JAR com.example.logdistributor.grpc.GrpcLogServer "$@" > grpc_server.log 2>&1 &
  echo "GrpcLogServer started. PID: $!"
}

start_main() {
  nohup $JAVA -cp $JAR com.example.wind.Main "$@" > main.log 2>&1 &
  echo "Main started. PID: $!"
}

start_stress() {
  nohup $JAVA -cp $JAR com.example.wind.LogStressTester "$@" > stress.log 2>&1 &
  echo "LogStressTester started. PID: $!"
}

case "$1" in
  server)
    shift; start_server "$@" ;;
  main)
    shift; start_main "$@" ;;
  stress)
    shift; start_stress "$@" ;;
  "" )
    start_server
    start_main
    start_stress 300000 8 dcl-test
    ;;
  *)
    echo "用法: $0 [server|main|stress] [args...]"
    exit 1
    ;;
esac 