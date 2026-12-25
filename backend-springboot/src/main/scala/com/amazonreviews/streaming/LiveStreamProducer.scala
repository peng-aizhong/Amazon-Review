package com.amazonreviews.streaming

import java.net.URI
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.time.Duration
import java.util.concurrent.{Executors, TimeUnit}

import com.fasterxml.jackson.databind.ObjectMapper

/**
 * 真实外部实时流生产者（方案 A）：
 * 增量轮询 Hacker News 官方 Firebase API（无需密钥，持续产生真实英文评论），
 * 映射为与 Amazon 评论事件相同的 Kafka 消息格式，写入 amazon-reviews-replay，
 * 由 FlinkAlertJob 实时窗口聚合与预警。
 *
 * 说明：Hacker News 不是 Amazon 评论，本模块用于证明“真实外部实时数据 → Kafka → Flink → 可视化”
 * 链路可工作；Amazon 官方 PA-API 不提供评论正文，故不宣称直连 Amazon 实时评论。
 */
object LiveStreamProducer {
  private val Base = "https://hacker-news.firebaseio.com/v0"
  private val client = HttpClient.newBuilder()
    .connectTimeout(Duration.ofSeconds(8))
    .followRedirects(HttpClient.Redirect.NORMAL)
    .build()
  private val mapper = new ObjectMapper()

  private val MaxPerTick = 40
  private val PollIntervalMs = 2000L
  private val Pool = Executors.newFixedThreadPool(6)

  @volatile private var worker: Thread = _

  def start(): String = synchronized {
    if (LiveStreamStatus.running) return LiveStreamStatus.toJson
    val t = new Thread(() => loop(), "hn-live-producer")
    t.setDaemon(true)
    worker = t
    LiveStreamStatus.running = true
    LiveStreamStatus.startedAt = System.currentTimeMillis()
    LiveStreamStatus.lastError = ""
    t.start()
    LiveStreamStatus.toJson
  }

  def stop(): String = synchronized {
    LiveStreamStatus.running = false
    if (worker != null) {
      worker.interrupt()
      worker = null
    }
    LiveStreamStatus.toJson
  }

  private def getJson(path: String): Option[com.fasterxml.jackson.databind.JsonNode] = {
    try {
      val req = HttpRequest.newBuilder(URI.create(Base + path))
        .timeout(Duration.ofSeconds(10)).GET().build()
      val resp = client.send(req, HttpResponse.BodyHandlers.ofString())
      if (resp.statusCode() == 200) Some(mapper.readTree(resp.body())) else None
    } catch { case _: Exception => None }
  }

  private val PosWords = Set("great", "excellent", "love", "best", "good", "awesome", "amazing",
    "helpful", "useful", "clean", "fast", "nice", "perfect", "impressed", "recommend")
  private val NegWords = Set("bad", "terrible", "worst", "broken", "bug", "buggy", "awful",
    "slow", "fail", "failed", "hate", "annoying", "useless", "crash", "crashes", "wrong", "horrible")

  /** 演示用简单英文情感映射：把 HN 评论文本映射到 1.0~5.0 评分，使低评分率等规则可触发。 */
  private def lexicalRating(text: String): Double = {
    val words = text.toLowerCase.split("[^a-z]+").filter(_.length > 1).toSet
    val pos = words.count(PosWords.contains)
    val neg = words.count(NegWords.contains)
    val score = 3.0 + 0.6 * (pos - neg)
    math.max(1.0, math.min(5.0, score))
  }

  private def loop(): Unit = {
    // 首次启动时从当前最新 item 往前接，避免一次性灌入历史数据
    val init = getJson("/maxitem.json").map(_.asLong()).getOrElse(0L)
    LiveStreamStatus.lastItemId = init
    while (LiveStreamStatus.running) {
      try {
        getJson("/maxitem.json") match {
          case Some(node) =>
            val maxId = node.asLong()
            val from = LiveStreamStatus.lastItemId + 1
            val ids = (from to maxId).take(MaxPerTick).toList
            if (ids.nonEmpty) {
              val futures = ids.map { id =>
                Pool.submit(new java.util.concurrent.Callable[Option[(Long, String)]] {
                  override def call(): Option[(Long, String)] =
                    getJson(s"/item/$id.json").flatMap { n =>
                      if (!"comment".equals(n.path("type").asText(""))) None
                      else {
                        val txt = n.path("text").asText("").trim
                        if (txt.isEmpty) None
                        else Some((id, mapper.writeValueAsString(n)))
                      }
                    }
                })
              }
              futures.foreach { f =>
                try {
                  f.get(15, TimeUnit.SECONDS).foreach { case (id, raw) =>
                    val n = mapper.readTree(raw)
                    val by = n.path("by").asText("anonymous")
                    val parent = n.path("parent").asLong(id)
                    val txt = java.util.regex.Pattern.compile("<[^>]+>").matcher(n.path("text").asText("")).replaceAll(" ").trim
                    val body = if (txt.length > 1000) txt.substring(0, 1000) else txt
                    if (body.nonEmpty) {
                      val asin = s"HN_$parent"
                      val event = StreamProducer.buildEvent(
                        s"hn_$by", asin, lexicalRating(body), body, "", "hackernews")
                      if (StreamProducer.send(asin, event)) {
                        LiveStreamStatus.sent += 1
                      }
                      LiveStreamStatus.polled += 1
                    }
                  }
                } catch { case _: Exception => }
              }
              LiveStreamStatus.lastItemId = ids.last
              LiveStreamStatus.polls += 1
            }
          case None => LiveStreamStatus.lastError = "cannot reach Hacker News API"
        }
      } catch {
        case e: InterruptedException => Thread.currentThread().interrupt()
        case e: Exception => LiveStreamStatus.lastError = e.getMessage
      }
      if (LiveStreamStatus.running) {
        try Thread.sleep(PollIntervalMs)
        catch { case _: InterruptedException => Thread.currentThread().interrupt() }
      }
    }
  }

  def main(args: Array[String]): Unit = {
    println("starting Hacker News live stream producer, press Ctrl+C to stop")
    start()
    try while (true) {
      Thread.sleep(5000)
      println(LiveStreamStatus.toJson)
    }
    finally stop()
  }
}

object LiveStreamStatus {
  @volatile var running: Boolean = false
  @volatile var startedAt: Long = 0L
  @volatile var polled: Long = 0L
  @volatile var sent: Long = 0L
  @volatile var lastItemId: Long = 0L
  @volatile var polls: Long = 0L
  @volatile var lastError: String = ""
  val source: String = "hackernews"

  def toJson: String = {
    val n = new ObjectMapper().createObjectNode()
    n.put("source", source)
    n.put("running", running)
    n.put("started_at", startedAt)
    n.put("items_polled", polled)
    n.put("events_sent", sent)
    n.put("last_item_id", lastItemId)
    n.put("polls", polls)
    n.put("last_error", lastError)
    n.put("topic", StreamProducer.Topic)
    mapperWrite(n)
  }

  private def mapperWrite(n: com.fasterxml.jackson.databind.node.ObjectNode): String =
    new ObjectMapper().writeValueAsString(n)
}
