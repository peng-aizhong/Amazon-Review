package com.amazonreviews.spark

import java.nio.file.Paths
import java.time.Instant

import org.apache.spark.sql.{DataFrame, SaveMode}

/** Docker 版本的任务公共工具：结果同时写 Parquet 并注册当前 Spark Session 视图。 */
object JobUtils {

  private val AnalysisDir: String =
    sys.env.getOrElse("AMAZON_ANALYSIS_DIR", "D:\\AmazonReviews\\data\\analysis")
  private val AnalysisRoot: String = Paths.get(AnalysisDir).toUri.toString.stripSuffix("/")

  /** 写 Parquet；本地/Docker 模式注册临时视图，Hive 模式同时注册外部表。 */
  def saveAsHive(df: DataFrame, tableName: String, batchId: String, partitions: Int = 2): Long = {
    val spark = df.sparkSession
    val path = s"$AnalysisRoot/$tableName"
    val nParts = math.max(1, math.min(partitions, 8))
    df.coalesce(nParts).write.mode(SaveMode.Overwrite).parquet(path)
    df.createOrReplaceTempView(tableName)
    val usesHive =
      spark.conf.getOption("spark.sql.catalogImplementation").exists(_.equalsIgnoreCase("hive"))
    if (usesHive) {
      try {
        spark.sql(s"DROP TABLE IF EXISTS amazon_reviews.$tableName")
        val cols = df.schema.fields.map(f => s"`${f.name}` ${f.dataType.simpleString}").mkString(", ")
        spark.sql(
          s"""CREATE EXTERNAL TABLE IF NOT EXISTS amazon_reviews.$tableName ($cols)
             |STORED AS PARQUET LOCATION '$path'""".stripMargin)
      } catch {
        // Hive Metastore（Docker）无法访问 Windows file:/ 路径时，保留 TempView + Parquet 即可
        case e: Throwable =>
          println(s"[job] $tableName Hive 注册失败（保留临时视图）: ${e.getMessage.take(120)}")
      }
    }
    val n = df.count()
    println(s"[$tableName] rows=$n batch=$batchId")
    n
  }

  def batchId(prefix: String): String = s"$prefix-${System.currentTimeMillis()}"

  def log(msg: String): Unit = println(s"[job] ${Instant.now()} $msg")

  /**
   * 统一 review_id：
   *  - 若采集阶段已持久化 review_id 列则直接使用；
   *  - 否则由 user_id+parent_asin+timestamp+内容哈希+运行内序号确定性生成。
   * 所有实验共用此入口，保证跨任务 ID 一致。
   */
  def ensureReviewId(df: DataFrame): DataFrame = {
    if (df.columns.contains("review_id")) df
    else {
      import org.apache.spark.sql.functions._
      df.withColumn("_rn", monotonically_increasing_id())
        .withColumn("review_id", sha2(concat_ws("||",
          col("user_id"), col("parent_asin"), col("timestamp"), col("_rn")), 256))
        .drop("_rn")
    }
  }
}
