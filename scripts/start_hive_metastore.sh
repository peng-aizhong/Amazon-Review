#!/usr/bin/env bash
# 本机 Hive Metastore（Thrift 9083，嵌入式 Derby 元数据库）
# 使用项目已打包的 Hive/Hadoop 依赖 + disruptor，无需另装 Hive 或 Docker
cd /d/AmazonReviews/tools/hive-metastore || exit 1
exec "/e/Program Files/Java/jdk-21.0.11/bin/java.exe" -Xmx1g \
  -Dhive.home.dir=D:/AmazonReviews/tools/hive-metastore \
  -Djdk.net.hosts.file=D:/AmazonReviews/tools/hdfs/conf/hosts \
  --add-opens=java.base/java.lang=ALL-UNNAMED \
  --add-opens=java.base/java.lang.invoke=ALL-UNNAMED \
  --add-opens=java.base/java.lang.reflect=ALL-UNNAMED \
  --add-opens=java.base/java.io=ALL-UNNAMED \
  --add-opens=java.base/java.util=ALL-UNNAMED \
  --add-opens=java.base/java.util.concurrent=ALL-UNNAMED \
  --add-opens=java.base/sun.nio.ch=ALL-UNNAMED \
  -cp 'D:/AmazonReviews/tools/backend-libs/*;D:/AmazonReviews/tools/hive-metastore/lib/*' \
  org.apache.hadoop.hive.metastore.HiveMetaStore -p 9083
