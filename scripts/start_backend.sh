#!/usr/bin/env bash
export MSYS2_ENV_CONV_EXCL=AMAZON_ANALYSIS_DIR
cd /d/AmazonReviews/backend-springboot
export AMAZON_USE_HIVE=true
export AMAZON_DATA_DIR='D:\AmazonReviews\data\collect\processed'
export AMAZON_ANALYSIS_DIR='/analysis'
export SPARK_MASTER="local[4]"
export SPARK_LOCAL_DIR='D:\AmazonReviews\data\spark-tmp'
export FRONTEND_DIST='D:\AmazonReviews\frontend\vue3-dashboard\dist'
export AMAZON_EXPERIMENTS_DIR='D:\AmazonReviews\experiments'
export AMAZON_OUTPUT_DIR='D:\AmazonReviews\data\model_output'
export FLINK_ALERTS_PATH='D:\AmazonReviews\data\model_output\flink_alerts.jsonl'
export RAG_MODEL_DIR='D:\AmazonReviews\models\bge-small-en-v1.5'
export KAFKA_BOOTSTRAP_SERVERS='localhost:9092'
# 可选：配置外部大模型（OpenAI 兼容接口），启用智能体 Agent 的大模型工具调用模式
# export LLM_API_KEY='sk-xxx'
# export LLM_API_BASE='https://api.xiaomimimo.com/v1'
# export LLM_MODEL='mimo-v2.6-flash'
exec "/e/Program Files/Java/jdk-21.0.11/bin/java.exe" -Xms512m -Xmx8g \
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
  --add-opens=java.security.jgss/sun.security.krb5=ALL-UNNAMED \
  -Djava.net.preferIPv4Stack=true \
  -Djdk.net.hosts.file=D:/AmazonReviews/tools/hdfs/conf/hosts \
  -cp 'target/classes;D:/AmazonReviews/tools/backend-libs/*' com.amazonreviews.AmazonReviewsApplication
