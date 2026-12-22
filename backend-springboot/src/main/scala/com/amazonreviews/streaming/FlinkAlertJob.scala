package com.amazonreviews.streaming

import java.time.Duration
import java.util.{ArrayList => JArrayList, List => JList}

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.flink.api.common.eventtime.{SerializableTimestampAssigner, WatermarkStrategy}
import org.apache.flink.api.common.serialization.SimpleStringSchema
import org.apache.flink.api.common.typeinfo.TypeInformation
import org.apache.flink.connector.kafka.source.KafkaSource
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer
import org.apache.flink.streaming.api.datastream.{DataStream, KeyedStream, WindowedStream}
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows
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
    alert_description: String)

  def main(args: Array[String]): Unit = {
    val env = StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(1)

    val source: KafkaSource[String] = KafkaSource.builder[String]()
      .setBootstrapServers(Bootstrap)
      .setTopics(Topic)
      .setGroupId("flink-alert-g0")
      .setStartingOffsets(OffsetsInitializer.earliest())
      .setValueOnlyDeserializer(new SimpleStringSchema())
      .build()

    implicit val evTi: TypeInformation[ReviewEvent] =
      TypeInformation.of(classOf[ReviewEvent])
    implicit val alTi: TypeInformation[WindowAlert] =
      TypeInformation.of(classOf[WindowAlert])

    val mapper = new ObjectMapper()

    val raw: DataStream[String] = env.fromSource(
      source,
      WatermarkStrategy.forBoundedOutOfOrderness[String](Duration.ofSeconds(5))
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
      WatermarkStrategy.forBoundedOutOfOrderness[ReviewEvent](Duration.ofSeconds(5))
        .withTimestampAssigner(new SerializableTimestampAssigner[ReviewEvent] {
          override def extractTimestamp(e: ReviewEvent, r: Long): Long = e.event_timestamp
        }))

    val keyed: KeyedStream[ReviewEvent, String] =
      withWm.keyBy((e: ReviewEvent) => e.parent_asin)

    val windowed: WindowedStream[ReviewEvent, String, TimeWindow] =
      // 演示用 10 秒滚动窗口（生产可改为 60s）
      keyed.window(TumblingEventTimeWindows.of(Time.seconds(10)))

    val alerts: DataStream[WindowAlert] =
      windowed.process(new AlertProcessFunction())

    // 落盘供前端读取（JSONL）
    val outPath = sys.props.get("flink.alerts.path")
      .orElse(sys.env.get("FLINK_ALERTS_PATH"))
      .getOrElse {
        val outDir = sys.env.getOrElse("AMAZON_OUTPUT_DIR", "/analysis/output")
        java.nio.file.Paths.get(outDir, "flink_alerts.jsonl").toString
      }
    alerts.addSink(new org.apache.flink.streaming.api.functions.sink.SinkFunction[WindowAlert] {
      private val mapper = new ObjectMapper()
      override def invoke(a: WindowAlert, context: org.apache.flink.streaming.api.functions.sink.SinkFunction.Context): Unit = {
        val f = new java.io.File(outPath)
        Option(f.getParentFile).foreach(_.mkdirs())
        val pw = new java.io.FileWriter(f, true)
        try {
          val n = mapper.createObjectNode()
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
          pw.write(mapper.writeValueAsString(n) + "\n")
        } finally pw.close()
      }
    })

    alerts.print("ALERT")
    env.execute("amazon-reviews-flink-alerts")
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

    def alert(t: String, level: String, desc: String): Unit =
      out.collect(FlinkAlertJob.WindowAlert(
        key, wStart, wEnd, reviewCount.toLong, avg, lowRatio, anom.toLong, t, level, desc))

    if (reviewCount >= 15) alert("burst", if (reviewCount >= 40) "high" else "medium",
      s"window reviews=$reviewCount users=${userCnt.size}")
    if (lowRatio >= 0.4 && reviewCount >= 5) alert("low_rating_ratio",
      if (lowRatio >= 0.7) "high" else "medium", f"low_rating_ratio=$lowRatio%.2f")
    if (anom >= 3) alert("anomaly_cluster",
      if (anom >= 8) "high" else "medium", s"anomaly_count=$anom")
    if (topUser >= 5) alert("user_burst",
      if (topUser >= 10) "high" else "medium", s"user_max_reviews_in_window=$topUser")
  }
}
