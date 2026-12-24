#!/usr/bin/env bash
# 启动 Flink 实时窗口预警作业（消费 Kafka amazon-reviews-replay，写 flink_alerts.jsonl）
# 前置：已运行 start_kafka.sh，且已创建 topic；先于 /api/jobs/run?job=replay 启动
cd /d/AmazonReviews/backend-springboot/target/flink-runtime || exit 1
mkdir -p /d/AmazonReviews/data/model_output
exec "/e/Program Files/Java/jdk-21.0.11/bin/java.exe" -Xmx1g \
  --add-opens=java.base/java.lang=ALL-UNNAMED \
  --add-opens=java.base/java.lang.invoke=ALL-UNNAMED \
  --add-opens=java.base/java.lang.reflect=ALL-UNNAMED \
  --add-opens=java.base/java.io=ALL-UNNAMED \
  --add-opens=java.base/java.net=ALL-UNNAMED \
  --add-opens=java.base/java.nio=ALL-UNNAMED \
  --add-opens=java.base/java.util=ALL-UNNAMED \
  --add-opens=java.base/java.util.concurrent=ALL-UNNAMED \
  --add-opens=java.base/sun.nio.ch=ALL-UNNAMED \
  --add-opens=java.base/sun.nio.cs=ALL-UNNAMED \
  -Dflink.alerts.path='D:\AmazonReviews\data\model_output\flink_alerts.jsonl' \
  -cp 'BOOT-INF/classes;BOOT-INF/lib/*' \
  com.amazonreviews.streaming.FlinkAlertJob
