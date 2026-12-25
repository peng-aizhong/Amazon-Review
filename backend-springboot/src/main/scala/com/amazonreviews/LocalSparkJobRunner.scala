package com.amazonreviews

import com.amazonreviews.rag.RagCorpusBuilder
import com.amazonreviews.spark._
import com.amazonreviews.streaming.ReplayProducer
import org.apache.spark.sql.SparkSession

/**
 * 所有 Spark 实验/功能作业的本地统一运行入口（IDEA 中右键 Run 本类即可）。
 *
 * 用法（Program arguments）：
 *   空 / list   —— 列出全部可用作业名
 *   all         —— 按依赖顺序运行全部分析作业（不含 review_id_backfill 与 replay）
 *   <job> [...] —— 运行指定作业，例如：review_stats anomaly sentiment
 *
 * 每个作业文件也自带 main，可在 IDEA 中分别右键单独运行。
 * 本机无 Hive Metastore 时设置环境变量 AMAZON_USE_HIVE=false。
 */
object LocalSparkJobRunner {

  val Jobs: Seq[(String, SparkSession => String)] = Seq(
    "review_id_backfill" -> ReviewIdBackfillJob.run,
    "review_stats" -> ReviewStatsJob.run,
    "anomaly" -> AnomalyDetectionJob.run,
    "duplicate" -> DuplicateReviewJob.run,
    "user_anomaly" -> UserAnomalyJob.run,
    "louvain" -> GraphCommunityJob.run,
    "graph_risk" -> GraphRiskSummaryJob.run,
    "risk" -> ProductRiskJob.run,
    "trend" -> ProductTrendJob.run,
    "sentiment" -> SentimentClassificationJob.run,
    "kmeans" -> ProductKMeansJob.run,
    "explainability" -> ModelExplainabilityJob.run,
    "rag_build" -> RagCorpusBuilder.run,
    "replay" -> ((s: SparkSession) => ReplayProducer.run(s, 1000, 50000)),
    "alert_ingest" -> AlertIngestJob.run
  )

  /** 分析作业依赖顺序（数据准备与流回放由用户按需单独触发） */
  val AllOrder: Seq[String] = Seq(
    "review_stats", "anomaly", "duplicate", "user_anomaly",
    "louvain", "graph_risk", "risk", "trend",
    "sentiment", "kmeans", "explainability", "rag_build", "alert_ingest"
  )

  def main(args: Array[String]): Unit = {
    if (args.isEmpty || args(0) == "list") {
      println("可用作业：" + Jobs.map(_._1).mkString(", "))
      println("运行全部分析作业：Program arguments = all")
      return
    }
    val targets = if (args(0) == "all") AllOrder else args.toSeq
    val spark = LocalSpark.get("spark-job-runner")
    try {
      targets.foreach { name =>
        val fn = Jobs.find(_._1 == name).map(_._2)
          .getOrElse(throw new IllegalArgumentException(
            s"未知作业 $name，可用：${Jobs.map(_._1).mkString(",")}"))
        println(s"========== $name ==========")
        println(fn(spark))
      }
      println(s"========== 全部完成：${targets.mkString(", ")} ==========")
    } finally {
      spark.stop()
    }
  }
}
