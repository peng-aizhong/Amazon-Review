package com.amazonreviews.controller

import java.util.concurrent.atomic.AtomicLong

import com.amazonreviews.entity.ApiResponse
import com.amazonreviews.streaming.{LiveStreamProducer, LiveStreamStatus, StreamProducer}
import com.fasterxml.jackson.databind.ObjectMapper
import org.springframework.web.bind.annotation._

/**
 * 实时数据接入接口（方案 A + B）：
 *  - POST /api/stream/review      单条实时评论上报 → Kafka → Flink 窗口预警
 *  - POST /api/stream/burst       批量突发评论（演示窗口规则触发）
 *  - POST /api/stream/live/start  启动 Hacker News 真实外部实时流
 *  - POST /api/stream/live/stop   停止实时流
 *  - GET  /api/stream/live/status 实时流运行状态
 *  - GET  /api/stream/status      接入总览
 */
@RestController
@RequestMapping(Array("/api/stream"))
class StreamIngestController {
  private val mapper = new ObjectMapper()
  private val submitted = new AtomicLong(0L)

  private def parse(body: String): Map[String, Any] = {
    if (body == null || body.trim.isEmpty) return Map.empty
    val root = mapper.readTree(body)
    val m = scala.collection.mutable.Map.empty[String, Any]
    root.fieldNames().forEachRemaining { k =>
      val v = root.get(k)
      m(k) = if (v.isNull) null
             else if (v.isNumber) v.asDouble()
             else if (v.isBoolean) v.asBoolean()
             else v.asText()
    }
    m.toMap
  }

  private def str(m: Map[String, Any], key: String, default: String): String =
    Option(m.getOrElse(key, null)).map(_.toString.trim).filter(_.nonEmpty).getOrElse(default)

  private def dbl(m: Map[String, Any], key: String, default: Double): Double =
    try Option(m.getOrElse(key, null)).map(_.toString.toDouble).getOrElse(default)
    catch { case _: Exception => default }

  @PostMapping(Array("/review"))
  def submitReview(@RequestBody body: String): String = {
    try {
      val m = parse(body)
      val userId = str(m, "user_id", s"live_${System.currentTimeMillis()}")
      val asin = str(m, "parent_asin", "LIVE_DEMO")
      val rating = math.max(1.0, math.min(5.0, dbl(m, "rating", 3.0)))
      val text = str(m, "text", "")
      val title = str(m, "title", "")
      if (text.isEmpty) return ApiResponse.err(400, "text cannot be empty")
      val json = StreamProducer.buildEvent(userId, asin, rating, text, title, "manual")
      if (!StreamProducer.send(asin, json))
        return ApiResponse.err(503, "Kafka unavailable, please start Kafka first")
      val total = submitted.incrementAndGet()
      ApiResponse.ok(ApiResponse.obj(
        ("topic", "\"" + StreamProducer.Topic + "\""),
        ("parent_asin", "\"" + asin.replace("\"", "") + "\""),
        ("user_id", "\"" + userId.replace("\"", "") + "\""),
        ("rating", rating.toString),
        ("submitted_total", total.toString)
      ))
    } catch {
      case e: Exception => ApiResponse.err(400, "invalid payload: " + e.getMessage)
    }
  }

  @PostMapping(Array("/burst"))
  def submitBurst(@RequestBody body: String): String = {
    try {
      val m = parse(body)
      val asin = str(m, "parent_asin", "LIVE_BURST")
      val count = math.max(1, math.min(100, dbl(m, "count", 20).toInt))
      val rating = math.max(1.0, math.min(5.0, dbl(m, "rating", 1.0)))
      val fixedUser = str(m, "user_id", "")
      val ts = System.currentTimeMillis()
      var ok = 0
      for (i <- 0 until count) {
        val uid = if (fixedUser.nonEmpty) fixedUser else s"burst_u${ts % 100000}_$i"
        val text = s"live burst test #$i rating=$rating at $ts"
        val json = StreamProducer.buildEvent(uid, asin, rating, text, "", "manual_burst")
        if (StreamProducer.send(asin, json)) ok += 1
      }
      submitted.addAndGet(ok)
      ApiResponse.ok(ApiResponse.obj(
        ("parent_asin", "\"" + asin.replace("\"", "") + "\""),
        ("sent", ok.toString),
        ("requested", count.toString)
      ))
    } catch {
      case e: Exception => ApiResponse.err(400, "invalid payload: " + e.getMessage)
    }
  }

  @PostMapping(Array("/live/start"))
  def startLive(): String = ApiResponse.ok(
    ApiResponse.obj(("live", LiveStreamProducer.start()), ("submitted_total", submitted.get().toString)))

  @PostMapping(Array("/live/stop"))
  def stopLive(): String = ApiResponse.ok(
    ApiResponse.obj(("live", LiveStreamProducer.stop()), ("submitted_total", submitted.get().toString)))

  @GetMapping(Array("/live/status"))
  def liveStatus(): String = ApiResponse.ok(ApiResponse.obj(
    ("live", LiveStreamStatus.toJson), ("submitted_total", submitted.get().toString)))

  @GetMapping(Array("/status"))
  def status(): String = ApiResponse.ok(ApiResponse.obj(
    ("kafka_bootstrap", "\"" + StreamProducer.Bootstrap + "\""),
    ("topic", "\"" + StreamProducer.Topic + "\""),
    ("submitted_total", submitted.get().toString),
    ("live", LiveStreamStatus.toJson)))
}
