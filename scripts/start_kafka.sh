#!/usr/bin/env bash
# 启动本机单节点 Kafka（KRaft 模式，端口 9092，数据目录 D:\AmazonReviews\data\kafka-logs）
cd /d/AmazonReviews/tools/kafka_2.13-4.4.0 || exit 1
exec "/e/Program Files/Java/jdk-21.0.11/bin/java.exe" -Xmx512m \
  -Dkafka.logs.dir=D:/AmazonReviews/logs \
  -cp 'libs/*' kafka.Kafka D:/AmazonReviews/tools/kafka-config/server.properties
