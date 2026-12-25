#!/usr/bin/env bash
# 本机 HDFS NameNode（RPC 9000 / Web 9870），使用项目 Hive 依赖所需 Hadoop 3.4.1 jar
cd /d/AmazonReviews/tools/hdfs || exit 1
exec "/e/Program Files/Java/jdk-21.0.11/bin/java.exe" -Xmx1g \
  -Djdk.net.hosts.file=D:/AmazonReviews/tools/hdfs/conf/hosts \
  -Dhadoop.home.dir=D:/AmazonReviews/tools/hdfs \
  -cp 'D:/AmazonReviews/tools/hdfs/conf;D:/AmazonReviews/tools/hdfs-deps/lib/*' \
  org.apache.hadoop.hdfs.server.namenode.NameNode
