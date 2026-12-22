package com.amazonreviews.spark

import org.apache.spark.sql.SparkSession

/** 本地 Hive 连接 SparkSession（供各 job 的 main 直接运行） */
object LocalSpark {
  def get(appName: String): SparkSession = {
    System.setProperty("java.net.preferIPv4Stack", "true")
    val spark = SparkSession.builder()
      .appName(appName)
      .master("local[*]")
      .config("spark.sql.catalogImplementation", "hive")
      .config("hive.metastore.uris", "thrift://localhost:9083")
      .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:9000")
      .config("spark.hadoop.dfs.client.use.datanode.hostname", "true")
      .config("spark.sql.shuffle.partitions", "8")
      .config("spark.local.dir", "D:\\AmazonReviews\\data\\spark-tmp")
      .config("spark.driver.host", "localhost")
      .config("spark.ui.enabled", "false")
      .config("spark.sql.session.timeZone", "UTC")
      .enableHiveSupport().getOrCreate()
    spark.sql("USE amazon_reviews")
    spark
  }
}
