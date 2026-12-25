package com.amazonreviews.spark

import java.nio.file.{Files, Path, Paths, StandardCopyOption}

import com.amazonreviews.util.ReviewId
import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.spark.storage.StorageLevel
import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.LongType

import scala.jdk.CollectionConverters._

/**
 * 统一 review_id 回填作业（Spark 实现）。
 *
 * 采用与 CollectService / ReviewId 完全一致的全局规则：
 *   base = sha256_hex( user_id || parent_asin || timestamp || title || text )
 *   完全相同的重复内容按行序追加 _2、_3 …（冲突消歧）
 *
 * 产出：
 *   1. <dst>/reviews_clean.parquet          新增 review_id 列（第一位）
 *   2. <dst>/review_text_features.parquet   回填同一 review_id 列（第一位），逐行对齐校验
 *   3. 复制 <src> 其余数据文件到 <dst>（已存在且大小相同则跳过）
 *   4. <dst>/review_id_backfill_report.json 回填统计（审计）
 *
 * 路径可通过系统属性 amazon.backfill.src / amazon.backfill.dst 或环境变量
 * AMAZON_BACKFILL_SRC / AMAZON_BACKFILL_DST 指定。
 */
object ReviewIdBackfillJob {

  private val DefaultSrc = "D:\\AmazonReviews\\data\\collect\\processed_bak"
  private val DefaultDst = "D:\\AmazonReviews\\data\\collect\\processed"
  private val Rule = "sha256(user_id||parent_asin||timestamp||title||text), 重复内容按行序追加 _2/_3"

  def run(spark: SparkSession): String = {
    val src = Paths.get(sys.props.getOrElse("amazon.backfill.src",
      sys.env.getOrElse("AMAZON_BACKFILL_SRC", DefaultSrc)))
    val dst = Paths.get(sys.props.getOrElse("amazon.backfill.dst",
      sys.env.getOrElse("AMAZON_BACKFILL_DST", DefaultDst)))
    Files.createDirectories(dst)

    val revPath = src.resolve("reviews_clean.parquet")
    val featPath = src.resolve("review_text_features.parquet")
    require(Files.exists(revPath), s"缺少 $revPath")
    require(Files.exists(featPath), s"缺少 $featPath")

    val rev = spark.read.parquet(revPath.toUri.toString)
    val feat = spark.read.parquet(featPath.toUri.toString)
    val n = rev.count()
    require(feat.count() == n, s"review_text_features 与 reviews 行数不一致：${feat.count()} vs $n")

    // 用 RDD zipWithIndex 生成全局稳定的行号，保证两表按原始文件行序严格对齐
    val revIdx = withRowIndex(spark, rev)
    val featIdx = withRowIndex(spark, feat)

    val checkCols = Seq("parent_asin", "user_id", "timestamp")
      .filter(rev.columns.contains)
      .filter(feat.columns.contains)
    if (checkCols.nonEmpty) {
      val a = revIdx.select(checkCols.map(col): _*).rdd.zipWithIndex()
        .map { case (r, i) => (i, checkCols.map(c => strOf(r, c))) }
      val b = featIdx.select(checkCols.map(col): _*).rdd.zipWithIndex()
        .map { case (r, i) => (i, checkCols.map(c => strOf(r, c))) }
      val bad = a.join(b).filter { case (_, (x, y)) => !x.sameElements(y) }.count()
      require(bad == 0, s"features 与 reviews 在 ${checkCols.mkString(",")} 上未逐行对齐，不一致行数=$bad")
    }

    // null 按空串参与拼接；sha2 输出小写十六进制，与 ReviewId.base 逐字节一致
    def payload(df: DataFrame): DataFrame = {
      def s(name: String): org.apache.spark.sql.Column =
        if (df.columns.contains(name)) coalesce(col(name).cast("string"), lit("")) else lit("")
      df.withColumn("_payload", concat_ws(ReviewId.Sep,
          s("user_id"), s("parent_asin"), s("timestamp"), s("title"), s("text")))
        .withColumn("_base", sha2(col("_payload"), 256))
    }

    val w = Window.partitionBy("_base").orderBy(col("_idx"))
    val keyed = payload(revIdx)
      .withColumn("_seq", row_number().over(w))
      .withColumn("review_id", when(col("_seq") === 1, col("_base"))
        .otherwise(concat(col("_base"), lit("_"), col("_seq"))))
      .persist(StorageLevel.MEMORY_AND_DISK)

    val stats = keyed.agg(
      countDistinct(col("_base")).as("unique_groups"),
      sum(when(col("_seq") === 2, 1).otherwise(0)).as("dup_groups"),
      sum(when(col("_seq") > 1, 1).otherwise(0)).as("dup_extra")
    ).first()
    val uniqueGroups = stats.getLong(0)
    val dupGroups = Option(stats.get(1)).map(_.toString.toLong).getOrElse(0L)
    val dupExtra = Option(stats.get(2)).map(_.toString.toLong).getOrElse(0L)
    require(keyed.select("review_id").distinct().count() == n, "review_id 仍有重复")

    val revOut = keyed.orderBy(col("_idx"))
      .select((col("review_id") +: rev.columns.map(col)): _*)
    val ids = keyed.select(col("_idx"), col("review_id"))
    val featOut = featIdx.join(ids, Seq("_idx")).orderBy(col("_idx"))
      .select((col("review_id") +: feat.columns.map(col)): _*)

    writeFirstColumnParquet(revOut, dst.resolve("reviews_clean.parquet"))
    writeFirstColumnParquet(featOut, dst.resolve("review_text_features.parquet"))
    keyed.unpersist()
    revIdx.unpersist()
    featIdx.unpersist()

    val copied = copyOtherFiles(src, dst)
    val mapper = new ObjectMapper()
    val report = mapper.createObjectNode()
    report.put("rule", Rule)
    report.put("rows", n)
    report.put("unique_content_groups", uniqueGroups)
    report.put("duplicate_content_groups", dupGroups)
    report.put("duplicate_extra_rows", dupExtra)
    report.put("reviews_has_review_id", revOut.columns.head == "review_id")
    report.put("features_has_review_id", featOut.columns.head == "review_id")
    report.putPOJO("copied_files", copied.asJava)
    mapper.writerWithDefaultPrettyPrinter()
      .writeValue(dst.resolve("review_id_backfill_report.json").toFile, report)

    s"review_id_backfill: rows=$n, unique_groups=$uniqueGroups, " +
      s"duplicate_groups=$dupGroups, duplicate_extra=$dupExtra, copied=${copied.size}"
  }

  /** 单分区保序编号，保证与 pyarrow 逐行读取顺序一致；显式持久化避免重算导致行号漂移。 */
  private def withRowIndex(spark: SparkSession, df: DataFrame): DataFrame = {
    val schema = df.schema.add("_idx", LongType)
    spark.createDataFrame(
      df.rdd.coalesce(1).zipWithIndex().map { case (r, i) => Row.fromSeq(r.toSeq :+ i) },
      schema
    ).persist(StorageLevel.MEMORY_AND_DISK)
  }

  private def strOf(r: Row, c: String): String =
    Option(r.getAs[Any](c)).map(_.toString).getOrElse("")

  /** 写出单文件 snappy Parquet 并原子替换目标路径。 */
  private def writeFirstColumnParquet(df: DataFrame, target: Path): Unit = {
    val tmp = target.resolveSibling(target.getFileName.toString + ".tmp_spark")
    df.coalesce(1).write.mode("overwrite").option("compression", "snappy")
      .parquet(tmp.toUri.toString)
    val part = Files.list(tmp).iterator().asScala
      .find(p => p.getFileName.toString.endsWith(".parquet"))
      .getOrElse(throw new IllegalStateException(s"未找到 Spark 输出 Parquet：$tmp"))
    Files.move(part, target, StandardCopyOption.REPLACE_EXISTING)
    Files.walk(tmp).iterator().asScala.toSeq.reverse.foreach(Files.delete)
  }

  private def copyOtherFiles(src: Path, dst: Path): List[String] =
    Files.list(src).iterator().asScala.filter(Files.isRegularFile(_))
      .filterNot { p =>
        val name = p.getFileName.toString
        name.startsWith("reviews_clean") || name.startsWith("review_text_features")
      }
      .filter { sp =>
        val dp = dst.resolve(sp.getFileName)
        if (!Files.exists(dp) || Files.size(dp) != Files.size(sp)) {
          Files.copy(sp, dp, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.COPY_ATTRIBUTES)
          true
        } else false
      }
      .map(_.getFileName.toString).toList.sorted

  def main(args: Array[String]): Unit = {
    val spark = LocalSpark.get("review-id-backfill")
    try println(run(spark)) finally spark.stop()
  }
}
