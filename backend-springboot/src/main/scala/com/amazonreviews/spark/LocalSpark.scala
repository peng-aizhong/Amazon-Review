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

  /** IDEA 直接右键运行时若缺少 JDK 21 --add-opens，提前给出明确提示而非冗长堆栈。 */
  private def checkJdkOpens(): Unit = try {
    val f = classOf[java.net.URI].getDeclaredField("string")
    f.setAccessible(true)
  } catch {
    case e: java.lang.reflect.InaccessibleObjectException =>
      System.err.println("[LocalSpark] JDK 21 缺少 --add-opens 参数，Hive SerDe 无法访问 java.net.URI.string。")
      System.err.println("[LocalSpark] 请在 IDEA Run Configuration 的 VM options 填入：-Xmx4g --add-opens=java.base/java.net=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED --add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.nio=ALL-UNNAMED --add-opens=java.base/java.io=ALL-UNNAMED --add-opens=java.base/sun.nio.ch=ALL-UNNAMED")
      throw new IllegalStateException("缺少 JDK 21 --add-opens 参数（见上方提示）", e)
    case _: Throwable => // 其他 JDK 版本或字段不存在时忽略
  }

  def get(appName: String): SparkSession = {
    checkJdkOpens()
    System.setProperty("java.net.preferIPv4Stack", "true")
    val useHive = sys.env.getOrElse("AMAZON_USE_HIVE", "true") == "true"
    val analysisDir = sys.env.getOrElse("AMAZON_ANALYSIS_DIR", DefaultAnalysisDir)
    java.nio.file.Files.createDirectories(Paths.get(analysisDir))
    java.nio.file.Files.createDirectories(Paths.get("D:\\AmazonReviews\\data\\spark-tmp"))

    val base = SparkSession.builder()
      .appName(appName)
      .master("local[*]")
      .config("spark.sql.shuffle.partitions", "16")
      .config("spark.sql.adaptive.enabled", "true")
      .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
      .config("spark.sql.autoBroadcastJoinThreshold", "-1")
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
      // IDEA 单独运行下游作业时，恢复本地已产出的分析结果表（临时视图优先于 Hive 表）
      LocalCatalog.registerAnalysisTables(spark, Paths.get(analysisDir))
    } else {
      val dataDir = sys.env.getOrElse("AMAZON_DATA_DIR", DefaultDataDir)
      LocalCatalog.initialize(spark, Paths.get(dataDir), Paths.get(analysisDir))
    }
    spark
  }
}
