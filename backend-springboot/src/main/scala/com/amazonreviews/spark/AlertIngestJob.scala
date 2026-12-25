package com.amazonreviews.spark

import java.nio.file.{Files, Paths}

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._

/**
 * 实验八-F：把 Flink 实时告警 JSONL 落成 Parquet 表 `flink_alerts`，
 * 供 Hive/SQL 工作台查询与后续统计（补全"告警只落 JSONL、未持久化"的缺口）。
 *
 * 去重口径：同一 alert_id 只保留 detected_at 最新的一条（Flink 端已有状态去重，
 * 这里再做一次读侧去重，防止历史 JSONL 中残留重复回放的旧行）。
 */
object AlertIngestJob {

  def run(spark: SparkSession): String = {
    val envPath = sys.env.get("FLINK_ALERTS_PATH")
      .orElse(sys.env.get("AMAZON_OUTPUT_DIR").map(d => Paths.get(d, "flink_alerts.jsonl").toString))
    val path = envPath.filter(p => Files.exists(Paths.get(p))).getOrElse {
      val defaults = Seq(
        "D:\\AmazonReviews\\data\\model_output\\flink_alerts.jsonl",
        "D:\\AmazonReviews\\data\\analysis\\output\\flink_alerts.jsonl")
      defaults.find(p => Files.exists(Paths.get(p)))
        .getOrElse(envPath.getOrElse(defaults.head))
    }
    val p = Paths.get(path)
    if (!Files.exists(p)) return s"flink_alerts.jsonl not found: $path"

    val raw0 = spark.read.json(p.toUri.toString)
    if (raw0.isEmpty) return s"flink_alerts.jsonl is empty: $path"

    val raw =
      if (raw0.columns.contains("alert_id")) raw0
      else raw0.withColumn("alert_id",
        concat_ws(":", col("parent_asin"), col("window_start"), col("alert_type")))

    val orderCol = if (raw.columns.contains("detected_at")) col("detected_at") else lit(0L)
    val w = Window.partitionBy("alert_id").orderBy(orderCol.desc)
    val dedup = raw
      .withColumn("_rn", row_number().over(w))
      .filter(col("_rn") === 1)
      .drop("_rn")

    val rawCount = raw0.count()
    val dedupCount = dedup.count()
    JobUtils.saveAsHive(dedup, "flink_alerts", JobUtils.batchId("alerts"), partitions = 1)
    s"flink_alerts: raw=$rawCount dedup=$dedupCount (input=$path)"
  }

  def main(args: Array[String]): Unit = {
    val spark = LocalSpark.get("alert-ingest")
    try println(run(spark)) finally spark.stop()
  }
}
