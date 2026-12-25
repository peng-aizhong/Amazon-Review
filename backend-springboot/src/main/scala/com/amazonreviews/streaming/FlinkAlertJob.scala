package com.amazonreviews.streaming

import java.time.Duration
import java.util.{ArrayList => JArrayList, List => JList}

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.flink.api.common.eventtime.{SerializableTimestampAssigner, WatermarkStrategy}
import org.apache.flink.api.common.serialization.SimpleStringSchema
import org.apache.flink.api.common.state.{ValueState, ValueStateDescriptor}
import org.apache.flink.api.common.typeinfo.TypeInformation
import org.apache.flink.configuration.Configuration
import org.apache.flink.connector.kafka.source.KafkaSource
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer
import org.apache.flink.streaming.api.CheckpointingMode
import org.apache.flink.streaming.api.datastream.{DataStream, KeyedStream, WindowedStream}
import org.apache.flink.streaming.api.environment.{CheckpointConfig, StreamExecutionEnvironment}
import org.apache.flink.streaming.api.functions.KeyedProcessFunction
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows
import org.apache.flink.streaming.api.windowing.triggers.ContinuousProcessingTimeTrigger
import org.apache.flink.streaming.api.windowing.time.Time
import org.apache.flink.streaming.api.windowing.windows.TimeWindow
import org.apache.flink.util.Collector

/**
 * 实验八-B：Flink 实时窗口预警（Java API，避免依赖 flink-streaming-scala）。
 *
 *  消费 Kafka 历史回放流 → Event Time 滚动窗口 → 四类规则：
 *    1 评论量突增  2 低评分比例升高  3 异常评论集中  4 单用户窗口内刷屏
 *
 * 独立 main 运行（与 Spark 不同 JVM）：IDE Run，或
 *   mvn exec:java -Dexec.mainClass=com.amazonreviews.streaming.FlinkAlertJob
 */
object FlinkAlertJob {

  val Bootstrap = sys.env
    .getOrElse("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
  val Topic = "amazon-reviews-replay"

  case class ReviewEvent(
    user_id: String, parent_asin: String, rating: Double,
    text: String, timestamp: Long, event_timestamp: Long)

  case class WindowAlert(
    parent_asin: String, window_start: Long, window_end: Long,
    review_count: Long, avg_rating: Double, low_rating_ratio: Double,
    anomaly_count: Long, alert_type: String, alert_level: String,
    alert_description: String,
    alert_id: String = "", detected_at: Long = 0L, window_lag_ms: Long = 0L)

  /**
   * 运行期指标（parallelism=1 时统计准确）：
   *   events — 已处理评论事件数；windows — 已触发窗口数；
   *   alerts_raw / alerts_emitted / alerts_dedup — 告警产出 / 去重后写出 / 被去重拦截；
   *   lag — 窗口触发时刻 - 窗口结束时刻（相对事件时间的延迟，加速回放时可为负）。
   */
  object AlertStats {
    val events = new java.util.concurrent.atomic.AtomicLong(0)
    val windows = new java.util.concurrent.atomic.AtomicLong(0)
    val alertsRaw = new java.util.concurrent.atomic.AtomicLong(0)
    val alertsEmitted = new java.util.concurrent.atomic.AtomicLong(0)
    val alertsDedup = new java.util.concurrent.atomic.AtomicLong(0)
    val startedAt = System.currentTimeMillis()
    // 滚动指标：吞度量取最近 10 秒，窗口延迟取最近 200 条告警，
    // 避免历史回放/积压事件把实时指标拉偏。
    private val recentEvents = new java.util.concurrent.ConcurrentLinkedQueue[Array[Long]]()
    private val recentLags = new java.util.concurrent.ConcurrentLinkedQueue[Array[Long]]()

    def recordEvents(cnt: Long): Unit = {
      recentEvents.add(Array(System.currentTimeMillis(), cnt))
      while (recentEvents.size() > 2000) recentEvents.poll()
    }
    def recordLag(lag: Long): Unit = {
      recentLags.add(Array(System.currentTimeMillis(), lag))
      while (recentLags.size() > 2000) recentLags.poll()
    }

    def toJson(elapsedOverrideMs: Long = -1L): String = {
      val elapsed = if (elapsedOverrideMs >= 0) elapsedOverrideMs
                    else math.max(1L, System.currentTimeMillis() - startedAt)
      val cutoff = System.currentTimeMillis() - 10000L
      var recentSum = 0L
      val it = recentEvents.iterator()
      while (it.hasNext) {
        val e = it.next()
        if (e(0) >= cutoff) recentSum += e(1)
        else recentEvents.remove(e)
      }
      var lagSum = 0L
      var lagCnt = 0L
      val lagIt = recentLags.iterator()
      while (lagIt.hasNext) {
        val e = lagIt.next()
        if (e(0) >= cutoff) { lagSum += e(1); lagCnt += 1 }
        else recentLags.remove(e)
      }
      val lagAvg = if (lagCnt == 0) 0.0 else lagSum.toDouble / lagCnt
      val m = new ObjectMapper()
      val n = m.createObjectNode()
      n.put("events_processed", events.get())
      n.put("windows_triggered", windows.get())
      n.put("alerts_raw", alertsRaw.get())
      n.put("alerts_emitted", alertsEmitted.get())
      n.put("alerts_deduplicated", alertsDedup.get())
      n.put("elapsed_ms", elapsed)
      n.put("throughput_events_per_sec", recentSum / 10.0)
      n.put("avg_window_lag_ms", lagAvg)
      m.writeValueAsString(n)
    }
  }

  def main(args: Array[String]): Unit = {
    val env = StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(1)

    // ---- 状态恢复：Checkpoint 每 10s 一次，EXACTLY_ONCE；取消作业时保留状态 ----
    env.enableCheckpointing(10_000L, CheckpointingMode.EXACTLY_ONCE)
    val cp = env.getCheckpointConfig
    cp.setMinPauseBetweenCheckpoints(5_000L)
    cp.setCheckpointTimeout(60_000L)
    cp.setMaxConcurrentCheckpoints(1)
    cp.setExternalizedCheckpointCleanup(
      CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION)
    val defaultCpDir =
      if (System.getProperty("os.name", "").toLowerCase.contains("win"))
        "file:///D:/AmazonReviews/data/flink-checkpoints"
      else "file:///tmp/flink-checkpoints"
    cp.setCheckpointStorage(sys.env.getOrElse("FLINK_CHECKPOINT_DIR", defaultCpDir))

    val source: KafkaSource[String] = KafkaSource.builder[String]()
      .setBootstrapServers(Bootstrap)
      .setTopics(Topic)
      .setGroupId("flink-alert-g0")
      // 实时消费者从最新 offset 起读，避免重启时把历史积压全部重放；
      // 历史回放由 POST /api/jobs/run?job=replay 显式触发（先启动 Flink 再回放）。
      .setStartingOffsets(OffsetsInitializer.latest())
      .setValueOnlyDeserializer(new SimpleStringSchema())
      .build()

    implicit val evTi: TypeInformation[ReviewEvent] =
      TypeInformation.of(classOf[ReviewEvent])
    implicit val alTi: TypeInformation[WindowAlert] =
      TypeInformation.of(classOf[WindowAlert])

    val mapper = new ObjectMapper()

    val raw: DataStream[String] = env.fromSource(
      source,
      WatermarkStrategy.forBoundedOutOfOrderness[String](Duration.ofSeconds(1))
        .withIdleness(Duration.ofSeconds(3))
        .withTimestampAssigner(new SerializableTimestampAssigner[String] {
          override def extractTimestamp(e: String, recTs: Long): Long = {
            try {
              val n = mapper.readTree(e)
              // 优先演示事件时间（连续），否则原始时间戳
              if (n.hasNonNull("event_timestamp")) n.path("event_timestamp").asLong()
              else n.path("timestamp").asLong()
            } catch { case _: Exception => System.currentTimeMillis() }
          }
        }),
      "kafka-reviews")

    val events: DataStream[ReviewEvent] = raw.map(
      (line: String) => {
        val n = mapper.readTree(line)
        val orig = n.path("timestamp").asLong(0L)
        val evt = if (n.hasNonNull("event_timestamp")) n.path("event_timestamp").asLong(orig)
        else orig
        // 每条 Kafka 消息只计一次事件，避免窗口多次触发重复统计吞吐
        FlinkAlertJob.AlertStats.events.incrementAndGet()
        FlinkAlertJob.AlertStats.recordEvents(1L)
        ReviewEvent(
          n.path("user_id").asText(""),
          n.path("parent_asin").asText(""),
          n.path("rating").asDouble(0.0),
          n.path("text").asText(""),
          orig, evt)
      })
      .filter((e: ReviewEvent) => e.parent_asin != null && e.parent_asin.nonEmpty)

    // 事件时间必须用演示 event_timestamp，不能再被原始 timestamp 覆盖
    val withWm: DataStream[ReviewEvent] = events.assignTimestampsAndWatermarks(
      WatermarkStrategy.forBoundedOutOfOrderness[ReviewEvent](Duration.ofSeconds(1))
        .withIdleness(Duration.ofSeconds(3))
        .withTimestampAssigner(new SerializableTimestampAssigner[ReviewEvent] {
          override def extractTimestamp(e: ReviewEvent, r: Long): Long = e.event_timestamp
        }))

    val keyed: KeyedStream[ReviewEvent, String] =
      withWm.keyBy((e: ReviewEvent) => e.parent_asin)

    val windowed: WindowedStream[ReviewEvent, String, TimeWindow] =
      // 演示用 5 秒事件时间滚动窗口；叠加 1 秒处理时间定时触发，
      // 保证低流量/空闲流下告警也能及时产出（重复触发由 alert_id 状态去重拦截）
      keyed.window(TumblingEventTimeWindows.of(Time.seconds(5)))
        .trigger(ContinuousProcessingTimeTrigger.of(Time.seconds(1)))

    val alerts: DataStream[WindowAlert] =
      windowed.process(new AlertProcessFunction())

    // 告警唯一 ID 去重：同一 (商品,窗口,类型) 只写出一次；状态随 Checkpoint 持久化，
    // 重复回放/重启后不会产生重复告警。
    val deduped: DataStream[WindowAlert] = alerts
      .keyBy((a: WindowAlert) => a.alert_id)
      .process(new DedupAlertFunction())

    // 落盘供前端读取（JSONL）：复用单个 writer，避免每条告警重新打开文件
    val outDir = sys.env.getOrElse("AMAZON_OUTPUT_DIR",
      if (System.getProperty("os.name", "").toLowerCase.contains("win"))
        "D:\\AmazonReviews\\data\\model_output"
      else "/analysis/output")
    val outPath = sys.props.get("flink.alerts.path")
      .orElse(sys.env.get("FLINK_ALERTS_PATH"))
      .getOrElse(java.nio.file.Paths.get(outDir, "flink_alerts.jsonl").toString)
    val statsPath = sys.props.get("flink.alert.stats.path")
      .orElse(sys.env.get("FLINK_ALERT_STATS_PATH"))
      .getOrElse(java.nio.file.Paths.get(outDir, "flink_alert_stats.json").toString)
    deduped.addSink(new AlertJsonlSink(outPath, statsPath))

    deduped.print("ALERT")
    env.execute("amazon-reviews-flink-alerts")
  }
}

/** 告警去重：按 alert_id 状态判重（状态随 Checkpoint 持久化）。 */
class DedupAlertFunction
  extends KeyedProcessFunction[String, FlinkAlertJob.WindowAlert, FlinkAlertJob.WindowAlert] {

  private var seen: ValueState[java.lang.Boolean] = _

  override def open(parameters: Configuration): Unit = {
    seen = getRuntimeContext.getState(
      new ValueStateDescriptor[java.lang.Boolean]("alert-seen", classOf[java.lang.Boolean]))
  }

  override def processElement(
      a: FlinkAlertJob.WindowAlert,
      ctx: KeyedProcessFunction[String, FlinkAlertJob.WindowAlert, FlinkAlertJob.WindowAlert]#Context,
      out: Collector[FlinkAlertJob.WindowAlert]): Unit = {
    if (seen.value() == null) {
      seen.update(java.lang.Boolean.TRUE)
      FlinkAlertJob.AlertStats.alertsEmitted.incrementAndGet()
      out.collect(a)
    } else {
      FlinkAlertJob.AlertStats.alertsDedup.incrementAndGet()
    }
  }
}

/** JSONL 追加写（Sink 生命周期内复用 BufferedWriter），并定期刷新运行指标。 */
class AlertJsonlSink(outPath: String, statsPath: String)
  extends RichSinkFunction[FlinkAlertJob.WindowAlert] {

  private var writer: java.io.BufferedWriter = _
  private var mapper: ObjectMapper = _
  private var sinceStats = 0

  override def open(parameters: Configuration): Unit = {
    val f = new java.io.File(outPath)
    Option(f.getParentFile).foreach(_.mkdirs())
    writer = new java.io.BufferedWriter(
      new java.io.OutputStreamWriter(new java.io.FileOutputStream(f, true), "UTF-8"))
    mapper = new ObjectMapper()
  }

  override def invoke(
      a: FlinkAlertJob.WindowAlert,
      context: org.apache.flink.streaming.api.functions.sink.SinkFunction.Context): Unit = {
    val n = mapper.createObjectNode()
    n.put("alert_id", a.alert_id)
    n.put("parent_asin", a.parent_asin)
    n.put("window_start", a.window_start)
    n.put("window_end", a.window_end)
    n.put("review_count", a.review_count)
    n.put("avg_rating", a.avg_rating)
    n.put("low_rating_ratio", a.low_rating_ratio)
    n.put("anomaly_count", a.anomaly_count)
    n.put("alert_type", a.alert_type)
    n.put("alert_level", a.alert_level)
    n.put("alert_description", a.alert_description)
    n.put("detected_at", a.detected_at)
    n.put("window_lag_ms", a.window_lag_ms)
    writer.write(mapper.writeValueAsString(n))
    writer.newLine()
    writer.flush()
    sinceStats += 1
    if (sinceStats >= 1) { sinceStats = 0; flushStats() }
  }

  private def flushStats(): Unit = try {
    val f = new java.io.File(statsPath)
    Option(f.getParentFile).foreach(_.mkdirs())
    java.nio.file.Files.write(f.toPath,
      FlinkAlertJob.AlertStats.toJson().getBytes("UTF-8"),
      java.nio.file.StandardOpenOption.CREATE, java.nio.file.StandardOpenOption.TRUNCATE_EXISTING)
  } catch { case _: Throwable => }

  override def close(): Unit = {
    try {
      if (writer != null) { writer.flush(); writer.close() }
    } finally flushStats()
  }
}

/** 窗口聚合 + 四类预警规则 */
class AlertProcessFunction
  extends ProcessWindowFunction[FlinkAlertJob.ReviewEvent, FlinkAlertJob.WindowAlert, String, TimeWindow] {

  type Ctx = ProcessWindowFunction[FlinkAlertJob.ReviewEvent, FlinkAlertJob.WindowAlert, String, TimeWindow]#Context

  override def process(
    key: String,
    ctx: Ctx,
    elements: java.lang.Iterable[FlinkAlertJob.ReviewEvent],
    out: Collector[FlinkAlertJob.WindowAlert]): Unit = {
    val n = elements.spliterator().estimateSize().toInt
    if (n <= 0) return
    var sum = 0.0
    var low = 0
    var anom = 0
    val userCnt = new java.util.HashMap[String, Integer]()
    val it = elements.iterator()
    while (it.hasNext) {
      val e = it.next()
      sum += e.rating
      if (e.rating <= 2) low += 1
      val t = if (e.text == null) "" else e.text
      if (t.length > 800 || t.count(_.isUpper) > 20 || t.count(_ == '!') > 4) anom += 1
      userCnt.put(e.user_id, Integer.valueOf(userCnt.getOrDefault(e.user_id, Integer.valueOf(0)).intValue() + 1))
    }
    val count = userCnt.size() // not review count; recompute
    var total = 0
    val uit = userCnt.values().iterator()
    while (uit.hasNext) total += uit.next().intValue()
    val reviewCount = total
    if (reviewCount <= 0) return
    val avg = sum / reviewCount
    val lowRatio = low.toDouble / reviewCount
    var topUser = 0
    val uit2 = userCnt.values().iterator()
    while (uit2.hasNext) {
      val v = uit2.next().intValue()
      if (v > topUser) topUser = v
    }

    val wStart = ctx.window.getStart
    val wEnd = ctx.window.getEnd
    FlinkAlertJob.AlertStats.windows.incrementAndGet()

    def alert(t: String, level: String, desc: String): Unit = {
      val now = ctx.currentProcessingTime()
      val alertId = s"$key:$wStart:$t"
      // 处理时间定时触发可能早于事件时间窗口结束，故延迟下界截断为 0，
      // 表示“从窗口结束到告警产出的等待时间”，避免出现负数。
      val lag = math.max(0L, math.min(60000L, now - wEnd))
      FlinkAlertJob.AlertStats.alertsRaw.incrementAndGet()
      FlinkAlertJob.AlertStats.recordLag(lag)
      out.collect(FlinkAlertJob.WindowAlert(
        key, wStart, wEnd, reviewCount.toLong, avg, lowRatio, anom.toLong, t, level, desc,
        alertId, now, lag))
    }

    if (reviewCount >= 8) alert("burst",
      if (reviewCount >= 40) "high" else if (reviewCount >= 15) "medium" else "low",
      s"window reviews=$reviewCount users=${userCnt.size}")
    if (lowRatio >= 0.25 && reviewCount >= 5) alert("low_rating_ratio",
      if (lowRatio >= 0.7) "high" else if (lowRatio >= 0.4) "medium" else "low",
      f"low_rating_ratio=$lowRatio%.2f")
    if (anom >= 1) alert("anomaly_cluster",
      if (anom >= 8) "high" else if (anom >= 3) "medium" else "low",
      s"anomaly_count=$anom")
    if (topUser >= 3) alert("user_burst",
      if (topUser >= 10) "high" else if (topUser >= 5) "medium" else "low",
      s"user_max_reviews_in_window=$topUser")
  }
}
