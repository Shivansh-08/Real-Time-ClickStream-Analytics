#!/usr/bin/env sh
set -eu

sleep 10
hdfs dfs -fs hdfs://namenode:8020 -mkdir -p /clickstream/raw_events
hdfs dfs -fs hdfs://namenode:8020 -chmod 777 /clickstream/raw_events
echo "HDFS directories created"
