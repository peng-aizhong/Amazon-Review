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
   * 统一 review_id（全局规则见 util.ReviewId）：
   *   sha256(user_id || parent_asin || timestamp || title || text)
   *  - 数据已持久化 review_id 列（采集/回填）→ 直接使用，仅对空值按同一公式回填；
   *  - 列缺失 → 用同一公式确定性派生（不再使用运行内单调序号，跨作业可复现）。
   * RAG 评论索引（RagCorpusBuilder）使用完全相同的 ID，证据可回查异常/重复/风险结果。
   */
  def ensureReviewId(df: DataFrame): DataFrame = {
    import org.apache.spark.sql.functions._
    val hasTitle = df.columns.contains("title")
    val hasText = df.columns.contains("text")
    val titleCol = if (hasTitle) coalesce(col("title"), lit("")) else lit("")
    val textCol = if (hasText) coalesce(col("text"), lit("")) else lit("")
    val fallback =
      sha2(concat_ws("||",
        coalesce(col("user_id"), lit("")),
        coalesce(col("parent_asin"), lit("")),
        coalesce(col("timestamp").cast("string"), lit("")),
        titleCol,
        textCol), 256)
    if (df.columns.contains("review_id")) {
      df.withColumn("review_id",
        when(col("review_id").isNull || col("review_id") === "", fallback)
          .otherwise(col("review_id")))
    } else {
      df.withColumn("review_id", fallback)
    }
  }

  /**
   * 将无 title/text/review_id 的文本特征表按 (user_id, parent_asin, timestamp) 关联 reviews，
   * 继承 reviews 中统一的 review_id，保证与异常/重复/风险等作业处于同一 ID 空间。
   */
  def attachReviewId(reviews: DataFrame, textFeat: DataFrame): DataFrame = {
    import org.apache.spark.sql.functions._
    val keyCols = Seq("user_id", "parent_asin", "timestamp")
    val idRef = reviews.select((Seq("review_id") ++ keyCols).map(col): _*)
      .dropDuplicates(keyCols ++ Seq("review_id"))
    textFeat.join(idRef, keyCols, "inner")
  }
}
