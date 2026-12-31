package com.amazonreviews.controller

import com.amazonreviews.entity.ApiResponse
import com.amazonreviews.streaming.{FlinkJobSupervisor, LiveStreamProducer, LiveStreamStatus, StreamProducer}
import org.springframework.web.bind.annotation._

/**
 * 真实外部实时流接入接口（方案 A）：
 *  - POST /api/stream/live/start  启动实时流（默认 Wikimedia EventStreams SSE）
 *  - POST /api/stream/live/stop   停止实时流
 *  - GET  /api/stream/live/status 实时流运行状态与吞吐
 *  - GET  /api/stream/status      接入总览
 *
 * 事件写入 Kafka topic amazon-reviews-replay，由 FlinkAlertJob 实时窗口分析。
 */
@RestController
@RequestMapping(Array("/api/stream"))
class StreamIngestController {

  @PostMapping(Array("/live/start"))
  def startLive(): String = {
    try {
      if (!LiveStreamStatus.running) {
        // 一键联动：确保 Kafka/Zookeeper 就绪 → 从 0 刷新累计告警 → 自动拉起 Flink 消费作业
        FlinkJobSupervisor.ensureKafka()
        FlinkJobSupervisor.resetData()
        FlinkJobSupervisor.startFlink()
      }
      ApiResponse.ok(ApiResponse.obj(("live", LiveStreamProducer.start())))
    } catch {
      case e: Throwable =>
        val msg = Option(e.getMessage).filter(_.nonEmpty).getOrElse(e.getClass.getSimpleName)
        ApiResponse.err(500, s"启动实时流失败：$msg")
    }
  }

  @PostMapping(Array("/live/stop"))
  def stopLive(): String = {
    try {
      val state = LiveStreamProducer.stop()
      FlinkJobSupervisor.stopFlink()
      ApiResponse.ok(ApiResponse.obj(("live", state)))
    } catch {
      case e: Throwable =>
        val msg = Option(e.getMessage).filter(_.nonEmpty).getOrElse(e.getClass.getSimpleName)
        ApiResponse.err(500, s"停止实时流失败：$msg")
    }
  }

  @GetMapping(Array("/live/status"))
  def liveStatus(): String = ApiResponse.ok(ApiResponse.obj(("live", LiveStreamStatus.toJson)))

  @GetMapping(Array("/status"))
  def status(): String = ApiResponse.ok(ApiResponse.obj(
    ("kafka_bootstrap", "\"" + StreamProducer.Bootstrap + "\""),
    ("topic", "\"" + StreamProducer.Topic + "\""),
    ("live", LiveStreamStatus.toJson)))
}
