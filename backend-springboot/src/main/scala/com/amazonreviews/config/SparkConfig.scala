package com.amazonreviews.config

import java.nio.file.Paths

import org.apache.spark.sql.SparkSession
import org.springframework.context.annotation.{Bean, Configuration}

/**
 * Docker / Windows 兼容 SparkSession。
 *  - Windows 本机：Hive Metastore + D 盘分析目录
 *  - Docker：可用环境变量覆盖为 /app/data、/analysis
 */
@Configuration
class SparkConfig {

  val Database: String = sys.env.getOrElse("AMAZON_DATABASE", "amazon_reviews")
  val DataDir: String = sys.env.getOrElse("AMAZON_DATA_DIR",
    "D:\\AmazonReviews\\data\\collect\\processed_bak")
  val AnalysisDir: String = sys.env.getOrElse("AMAZON_ANALYSIS_DIR",
    "D:\\AmazonReviews\\data\\analysis")
  val SparkMaster: String = sys.env.getOrElse("SPARK_MASTER", "local[*]")
  val SparkLocalDir: String = sys.env.getOrElse("SPARK_LOCAL_DIR",
    "D:\\AmazonReviews\\data\\spark-tmp")
  val UseHive: String = sys.env.getOrElse("AMAZON_USE_HIVE", "true")

  @Bean(destroyMethod = "stop")
  def sparkSession: SparkSession = {
    System.setProperty("java.net.preferIPv4Stack", "true")
    java.nio.file.Files.createDirectories(java.nio.file.Paths.get(AnalysisDir))
    java.nio.file.Files.createDirectories(java.nio.file.Paths.get(SparkLocalDir))

    val builder = SparkSession.builder()
      .appName("amazon-reviews-spark")
      .master(SparkMaster)
      .config("spark.sql.warehouse.dir", AnalysisDir + "/warehouse")
      .config("spark.sql.shuffle.partitions", "8")
      .config("spark.local.dir", SparkLocalDir)
      .config("spark.driver.host", "localhost")
      .config("spark.ui.enabled", "false")
      .config("spark.sql.session.timeZone", "UTC")

    val withHive =
      if (UseHive == "true") {
        builder
          .config("spark.sql.catalogImplementation", "hive")
          .config("hive.metastore.uris", "thrift://localhost:9083")
          .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:9000")
          .config("spark.hadoop.dfs.client.use.datanode.hostname", "true")
          .enableHiveSupport()
      } else {
        builder.config("spark.sql.catalogImplementation", "in-memory")
      }

    val spark = withHive.getOrCreate()
    try {
      spark.sql(s"CREATE DATABASE IF NOT EXISTS $Database")
      spark.sql(s"USE $Database")
      LocalCatalog.initialize(spark, Paths.get(DataDir), Paths.get(AnalysisDir))
    } catch {
      case e: Throwable =>
        println(s"[spark] catalog init warn: ${e.getMessage}")
    }
    spark
  }
}
