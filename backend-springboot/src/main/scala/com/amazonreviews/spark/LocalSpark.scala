package com.amazonreviews.spark

import java.nio.file.Paths

import com.amazonreviews.config.LocalCatalog
import org.apache.spark.sql.SparkSession

/**
 * 本地运行各 Job 的 main 时使用的 SparkSession。
 *
 *  - AMAZON_USE_HIVE=true（默认）：连接 Hive Metastore + HDFS，适用于 Docker/Hadoop 环境
 *  - AMAZON_USE_HIVE=false：in-memory catalog + LocalCatalog.initialize，适用于本机直接运行
 *  - 路径可由 AMAZON_DATA_DIR / AMAZON_ANALYSIS_DIR 覆盖
 */
object LocalSpark {
  private val DefaultDataDir = "D:\\AmazonReviews\\data\\collect\\processed"
  private val DefaultAnalysisDir = "D:\\AmazonReviews\\data\\analysis"

  def get(appName: String): SparkSession = {
    System.setProperty("java.net.preferIPv4Stack", "true")
    val useHive = sys.env.getOrElse("AMAZON_USE_HIVE", "true") == "true"
    val analysisDir = sys.env.getOrElse("AMAZON_ANALYSIS_DIR", DefaultAnalysisDir)
    java.nio.file.Files.createDirectories(Paths.get(analysisDir))
    java.nio.file.Files.createDirectories(Paths.get("D:\\AmazonReviews\\data\\spark-tmp"))

    val base = SparkSession.builder()
      .appName(appName)
      .master("local[*]")
      .config("spark.sql.shuffle.partitions", "8")
      .config("spark.local.dir", "D:\\AmazonReviews\\data\\spark-tmp")
      .config("spark.driver.host", "localhost")
      .config("spark.ui.enabled", "false")
      .config("spark.sql.session.timeZone", "UTC")

    val spark =
      if (useHive) {
        base.config("spark.sql.catalogImplementation", "hive")
          .config("hive.metastore.uris", "thrift://localhost:9083")
          .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:9000")
          .config("spark.hadoop.dfs.client.use.datanode.hostname", "true")
          .enableHiveSupport().getOrCreate()
      } else {
        base.config("spark.sql.catalogImplementation", "in-memory").getOrCreate()
      }

    if (useHive) {
      spark.sql("USE amazon_reviews")
    } else {
      val dataDir = sys.env.getOrElse("AMAZON_DATA_DIR", DefaultDataDir)
      LocalCatalog.initialize(spark, Paths.get(dataDir), Paths.get(analysisDir))
    }
    spark
  }
}
