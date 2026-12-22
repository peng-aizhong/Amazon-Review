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

  /**
   * 数据目录解析（与 CollectService 输出目录统一）：
   *   1. 环境变量 AMAZON_DATA_DIR
   *   2. data/collect/processed（采集默认输出）
   *   3. data/collect/processed_bak（历史备份，仅当 processed 缺文件时回退）
   */
  val DataDir: String = {
    val processed = "D:\\AmazonReviews\\data\\collect\\processed"
    val backup = "D:\\AmazonReviews\\data\\collect\\processed_bak"
    def hasData(p: String): Boolean =
      java.nio.file.Files.exists(Paths.get(p, "reviews_clean.parquet"))
    sys.env.get("AMAZON_DATA_DIR").getOrElse {
      if (hasData(processed)) processed
      else if (hasData(backup)) {
        System.err.println(s"[spark] $processed 缺少数据，回退使用 $backup")
        backup
      } else processed
    }
  }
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
        val missing = Seq("reviews_clean.parquet", "review_text_features.parquet",
          "user_product_edges.parquet", "product_metadata.parquet")
          .filterNot(f => java.nio.file.Files.exists(Paths.get(DataDir, f)))
        System.err.println(s"[spark] FATAL catalog init failed: ${e.getMessage}")
        System.err.println(s"[spark] DataDir=$DataDir  missing=${if (missing.isEmpty) "(none)" else missing.mkString(",")}")
        System.err.println(s"[spark] 请先运行数据采集（POST /api/collect/start）或设置 AMAZON_DATA_DIR")
        throw new IllegalStateException(
          s"Spark catalog init failed, missing=${missing.mkString(",")} in $DataDir", e)
    }
    spark
  }
}
