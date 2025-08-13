#!/bin/bash

for cls in com.example.logdistributor.grpc.GrpcLogServer com.example.wind.Main com.example.wind.LogStressTester; do
  pids=$(ps aux | grep "$cls" | grep -v grep | awk '{print $2}')
  if [ -n "$pids" ]; then
    echo "Killing $cls: $pids"
    kill $pids
  else
    echo "$cls not running."
  fi
done 