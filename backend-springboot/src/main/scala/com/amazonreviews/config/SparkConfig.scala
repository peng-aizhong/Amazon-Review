package com.amazonreviews.config

import org.apache.spark.sql.SparkSession
import org.springframework.context.annotation.{Bean, Configuration}

/**
 * SparkSession 工厂（由原 common/SparkSessionFactory 迁入）。
 *
 * 环境事实：
 *  - HDFS：Docker 部署，hdfs://namenode:9000（Windows hosts 已映射 namenode→127.0.0.1）
 *  - Hive：3.1.3，Metastore thrift://localhost:9083，数据库 amazon_reviews
 *  - 版本矩阵：Spark 4.0.5 / Scala 2.13 / JDK 21
 *
 * JVM 注意：本机 localhost 的 IPv6 监听存在转发挂死，必须强制 IPv4。
 */
@Configuration
class SparkConfig {

  val HdfsUri: String = "hdfs://namenode:9000"
  val MetastoreUri: String = "thrift://localhost:9083"
  val Database: String = "amazon_reviews"

  /** HDFS 分析层输出根目录 */
  val AnalysisRoot: String = s"$HdfsUri/amazon-reviews/analysis"

  @Bean(destroyMethod = "stop")
  def sparkSession: SparkSession = {
    System.setProperty("java.net.preferIPv4Stack", "true")
    val builder = SparkSession.builder()
      .appName("amazon-reviews-springboot")
      .master("local[*]")
      .config("spark.sql.catalogImplementation", "hive")
      .config("hive.metastore.uris", MetastoreUri)
      .config("spark.hadoop.fs.defaultFS", HdfsUri)
      .config("spark.hadoop.dfs.client.use.datanode.hostname", "true")
      .config("spark.sql.warehouse.dir", s"$HdfsUri/amazon-reviews/warehouse")
      .config("spark.sql.shuffle.partitions", "8")
      // C 盘空间紧张，shuffle/临时文件放到 D 盘，避免 FileNotFoundException
      .config("spark.local.dir", "D:\\AmazonReviews\\data\\spark-tmp")
      .config("spark.driver.host", "localhost")
      .config("spark.ui.enabled", "false")
      .config("spark.sql.session.timeZone", "UTC")
      .enableHiveSupport()
    val spark = builder.getOrCreate()
    spark.sql(s"USE $Database")
    spark
  }
}
