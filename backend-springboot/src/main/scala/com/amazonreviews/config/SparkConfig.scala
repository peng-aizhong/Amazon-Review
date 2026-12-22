package com.amazonreviews.config

import java.nio.file.Paths

import org.apache.spark.sql.SparkSession
import org.springframework.context.annotation.{Bean, Configuration}

/**
 * Docker/本机兼容的 SparkSession。
 *
 * 原始项目依赖外部 HDFS、Hive Metastore 和 MySQL。Mac 演示环境改为：
 *  - Spark 使用内存型 Session Catalog；
 *  - 7 张基础表从挂载的已处理数据初始化；
 *  - 分析任务结果写到持久卷，并在当前会话注册为临时视图。
 */
@Configuration
class SparkConfig {

  val Database: String = sys.env.getOrElse("AMAZON_DATABASE", "amazon_reviews")
  val DataDir: String = sys.env.getOrElse("AMAZON_DATA_DIR", "/app/data")
  val AnalysisDir: String = sys.env.getOrElse("AMAZON_ANALYSIS_DIR", "/analysis")
  val SparkMaster: String = sys.env.getOrElse("SPARK_MASTER", "local[2]")

  @Bean(destroyMethod = "stop")
  def sparkSession: SparkSession = {
    System.setProperty("java.net.preferIPv4Stack", "true")
    val builder = SparkSession.builder()
      .appName("amazon-reviews-local-docker")
      .master(SparkMaster)
      .config("spark.sql.catalogImplementation", "in-memory")
      .config("spark.sql.warehouse.dir", AnalysisDir + "/warehouse")
      .config("spark.sql.shuffle.partitions", "8")
      .config(
        "spark.local.dir",
        sys.env.getOrElse("SPARK_LOCAL_DIR", AnalysisDir + "/spark-tmp")
      )
      .config(
        "spark.driver.host",
        sys.env.getOrElse("SPARK_DRIVER_HOST", "127.0.0.1")
      )
      .config("spark.ui.enabled", "false")
      .config("spark.sql.session.timeZone", "UTC")

    val spark = builder.getOrCreate()
    spark.sql(s"CREATE DATABASE IF NOT EXISTS $Database")
    spark.sql(s"USE $Database")
    LocalCatalog.initialize(spark, Paths.get(DataDir), Paths.get(AnalysisDir))
    spark
  }
}
