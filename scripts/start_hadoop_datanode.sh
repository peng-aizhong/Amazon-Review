#!/usr/bin/env bash
# 本机 HDFS DataNode（RPC 9866 / Web 9864），配合 start_hadoop_namenode.sh 使用
cd /d/AmazonReviews/tools/hdfs || exit 1
exec "/e/Program Files/Java/jdk-21.0.11/bin/java.exe" -Xmx1g \
  -Djdk.net.hosts.file=D:/AmazonReviews/tools/hdfs/conf/hosts \
  -Dhadoop.home.dir=D:/AmazonReviews/tools/hdfs \
  -cp 'D:/AmazonReviews/tools/hdfs/conf;D:/AmazonReviews/tools/hdfs-deps/lib/*' \
  org.apache.hadoop.hdfs.server.datanode.DataNode
