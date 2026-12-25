package com.amazonreviews.controller

import java.util.concurrent.{ConcurrentHashMap, Executors, TimeUnit}
import java.util.concurrent.atomic.AtomicInteger

import com.amazonreviews.entity.ApiResponse
import com.amazonreviews.spark._
import com.amazonreviews.streaming.ReplayProducer
import org.apache.spark.sql.SparkSession
import org.springframework.web.bind.annotation._

/**
 * 实验作业调度 API：POST /api/jobs/run?job=xxx  异步执行，GET /api/jobs 查看状态。
 */
@RestController
@RequestMapping(Array("/api/jobs"))
class JobsController(spark: SparkSession) {

  // 固定 2 并发：可同时跑两个 Spark 作业，避免误显示 RUNNING 实际排队
  private val pool = Executors.newFixedThreadPool(2, new java.util.concurrent.ThreadFactory {
    private val n = new AtomicInteger(0)
    override def newThread(r: Runnable): Thread = {
      val t = new Thread(r, s"exp-job-${n.incrementAndGet()}")
      t.setDaemon(true)
      t
    }
  })

  private val status = new ConcurrentHashMap[String, java.util.Map[String, String]]()

  private val Jobs: Map[String, SparkSession => String] = Map(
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
    "rag_build" -> com.amazonreviews.rag.RagCorpusBuilder.run,
    // Mac 演示环境限制 Driver 堆内存，回放 5 万条历史评论即可验证完整链路。
    "replay" -> { s => ReplayProducer.run(s, 1000, 50000) },
    // Flink 告警 JSONL → Parquet/Hive 表 flink_alerts（去重后持久化）
    "alert_ingest" -> AlertIngestJob.run
  )

  @PostMapping(Array("/run"))
  def runJob(@RequestParam(name = "job") job: String): String = {
    val fn = Jobs.getOrElse(job, return ApiResponse.err(404,
      s"unknown job=$job, allowed=${Jobs.keys.mkString(",")}"))
    // compute 原子转换：QUEUED 占坑，完成后才能再次提交
    val placeholder = new java.util.concurrent.ConcurrentHashMap[String, String](
      java.util.Map.of("status", "QUEUED", "progress", "queued", "result", ""))
    val rejected = new java.util.concurrent.atomic.AtomicReference[String]()
    status.compute(job, (_: String, old: java.util.Map[String, String]) => {
      if (old != null && (old.get("status") == "RUNNING" || old.get("status") == "QUEUED")) {
        rejected.set(old.get("status"))
        old // 不替换
      } else placeholder
    })
    if (rejected.get() != null) {
      return ApiResponse.err(409, s"job $job already ${rejected.get()}")
    }
    pool.submit(new Runnable {
      override def run(): Unit = {
        val st = status.get(job)
        try {
          st.put("status", "RUNNING")
          st.put("progress", "running")
          val r = fn(spark)
          st.put("status", "SUCCESS")
          st.put("result", r)
          st.put("progress", "done")
        } catch {
          case e: Throwable =>
            st.put("status", "FAILED")
            st.put("result", Option(e.getMessage).getOrElse(e.toString))
            st.put("progress", "failed")
        }
      }
    })
    ApiResponse.ok(ApiResponse.obj(("job", ApiResponse.str(job)), ("status", "\"QUEUED\"")))
  }

  @GetMapping(Array("/status"))
  def statusAll(): String = {
    val items = Jobs.keys.toSeq.sorted.map { j =>
      val m = status.get(j)
      val st = if (m == null) "IDLE" else m.get("status")
      val res = if (m == null) "" else Option(m.get("result")).getOrElse("")
      s"""{"job":"$j","status":"$st","result":${ApiResponse.str(res)}}"""
    }
    ApiResponse.ok("[" + items.mkString(",") + "]")
  }

  @GetMapping(Array("/status/{job}"))
  def statusOne(@PathVariable job: String): String = {
    val m = status.get(job)
    if (m == null) ApiResponse.ok(ApiResponse.obj(
      ("job", ApiResponse.str(job)), ("status", "\"IDLE\"")))
    else ApiResponse.ok(ApiResponse.obj(
      ("job", ApiResponse.str(job)),
      ("status", ApiResponse.str(m.get("status"))),
      ("progress", ApiResponse.str(Option(m.get("progress")).getOrElse(""))),
      ("result", ApiResponse.str(Option(m.get("result")).getOrElse("")))))
  }
}
