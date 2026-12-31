package com.amazonreviews.streaming

import java.io.{BufferedReader, InputStream, InputStreamReader}
import java.net.URI
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.nio.charset.StandardCharsets
import java.time.Duration
import java.util.concurrent.{Executors, TimeUnit}

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.ObjectMapper

/**
 * 真实外部实时流生产者（方案 A）：
 * 默认接入 Wikimedia EventStreams 官方 SSE 实时编辑流（约 20~30 条/秒，无需密钥），
 * 把持续产生的真实事件映射为 Kafka 评论事件格式，写入 amazon-reviews-replay，
 * 由 FlinkAlertJob 实时窗口聚合与预警。
 *
 * 可通过环境变量 LIVE_SOURCE=hn 切换为 Hacker News 官方 Firebase API 增量轮询（低速备选）。
 *
 * 口径说明：二者均非 Amazon 评论。Amazon 官方 PA-API 不提供评论正文，
 * 本模块用于证明“真实外部新数据 → Kafka → Flink → 可视化”链路可工作。
 */
object LiveStreamProducer {
  private val WmUrl = "https://stream.wikimedia.org/v2/stream/recentchange"
  private val HnBase = "https://hacker-news.firebaseio.com/v0"
  private val Source = sys.env.getOrElse("LIVE_SOURCE", "wikimedia").toLowerCase
  private val client = HttpClient.newBuilder()
    .connectTimeout(Duration.ofSeconds(8))
    .followRedirects(HttpClient.Redirect.NORMAL)
    .build()
  private val mapper = new ObjectMapper()

  private val MaxPerTick = 60
  private val PollIntervalMs = 1000L
  private val Pool = Executors.newFixedThreadPool(8)

  @volatile private var worker: Thread = _
  @volatile private var activeStream: InputStream = _

  def start(): String = synchronized {
    if (LiveStreamStatus.running) return LiveStreamStatus.toJson
    val t = new Thread(() => {
      if (Source == "hn") hnLoop() else wikimediaLoop()
    }, "live-stream-producer")
    t.setDaemon(true)
    worker = t
    LiveStreamStatus.running = true
    LiveStreamStatus.startedAt = System.currentTimeMillis()
    LiveStreamStatus.polled = 0L
    LiveStreamStatus.sent = 0L
    LiveStreamStatus.lastItemId = 0L
    LiveStreamStatus.polls = 0L
    LiveStreamStatus.lastEventAt = 0L
    LiveStreamStatus.lastError = ""
    t.start()
    LiveStreamStatus.toJson
  }

  def stop(): String = synchronized {
    LiveStreamStatus.running = false
    if (activeStream != null) {
      try activeStream.close() catch { case _: Exception => }
      activeStream = null
    }
    if (worker != null) {
      worker.interrupt()
      worker = null
    }
    LiveStreamStatus.toJson
  }

  private def getJson(path: String): Option[JsonNode] = {
    try {
      val req = HttpRequest.newBuilder(URI.create(HnBase + path))
        .timeout(Duration.ofSeconds(8)).GET().build()
      val resp = client.send(req, HttpResponse.BodyHandlers.ofString())
      if (resp.statusCode() == 200) Some(mapper.readTree(resp.body())) else None
    } catch { case _: Exception => None }
  }

  private val PosWords = Set("great", "excellent", "love", "best", "good", "awesome", "amazing",
    "helpful", "useful", "clean", "fast", "nice", "perfect", "impressed", "recommend", "fixed", "improved")
  private val NegWords = Set("bad", "terrible", "worst", "broken", "bug", "buggy", "awful",
    "slow", "fail", "failed", "hate", "annoying", "useless", "crash", "crashes", "wrong", "horrible", "revert", "vandalism")

  /** 演示用简单英文情感映射：把文本映射到 1.0~5.0 评分，使低评分率等规则可触发。 */
  private def lexicalRating(text: String): Double = {
    val words = text.toLowerCase.split("[^a-z]+").filter(_.length > 1).toSet
    val pos = words.count(PosWords.contains)
    val neg = words.count(NegWords.contains)
    math.max(1.0, math.min(5.0, 3.0 + 0.6 * (pos - neg)))
  }

  private def publish(userId: String, asin: String, rating: Double, text: String, title: String, src: String): Unit = {
    val body = if (text.length > 1000) text.substring(0, 1000) else text
    if (body.isEmpty) return
    val event = StreamProducer.buildEvent(userId, asin, rating, body, title, src)
    if (StreamProducer.send(asin, event)) LiveStreamStatus.sent += 1
    LiveStreamStatus.polled += 1
    LiveStreamStatus.lastEventAt = System.currentTimeMillis()
  }

  /** 默认：Wikimedia EventStreams SSE 实时流（高吞吐、零轮询延迟） */
  private def wikimediaLoop(): Unit = {
    while (LiveStreamStatus.running) {
      try {
        val req = HttpRequest.newBuilder(URI.create(WmUrl))
          .header("Accept", "text/event-stream")
          .header("User-Agent", "AmazonReviewsLiveStream/1.0 (streaming-analytics-demo)")
          .GET().build()
        val resp = client.send(req, HttpResponse.BodyHandlers.ofInputStream())
        val is = resp.body()
        activeStream = is
        val reader = new BufferedReader(new InputStreamReader(is, StandardCharsets.UTF_8))
        var line = reader.readLine()
        while (line != null && LiveStreamStatus.running) {
          if (line.startsWith("data: ")) {
            try {
              val n = mapper.readTree(line.substring(6))
              val typ = n.path("type").asText("")
              val isBot = n.path("bot").asBoolean(false)
              val comment = n.path("comment").asText("").trim
              if ((typ == "edit" || typ == "new") && !isBot && comment.nonEmpty) {
                val user = n.path("user").asText("anonymous")
                val domain = n.path("meta").path("domain").asText("unknown")
                val title = n.path("title").asText("")
                publish("wm_" + user, "WM_" + domain, lexicalRating(comment), comment, title, "wikimedia")
              }
            } catch { case _: Exception => }
          }
          line = reader.readLine()
        }
        reader.close()
      } catch {
        case e: InterruptedException => Thread.currentThread().interrupt()
        case e: Exception =>
          if (LiveStreamStatus.running) {
            LiveStreamStatus.lastError = Option(e.getMessage).getOrElse("SSE disconnected")
            try Thread.sleep(2000) catch { case _: InterruptedException => Thread.currentThread().interrupt() }
          }
      }
    }
  }

  /** 备选：Hacker News 官方 Firebase API 增量轮询 */
  private def hnLoop(): Unit = {
    val init = getJson("/maxitem.json").map(_.asLong()).getOrElse(0L)
    LiveStreamStatus.lastItemId = init
    while (LiveStreamStatus.running) {
      try {
        getJson("/maxitem.json") match {
          case Some(node) =>
            val maxId = node.asLong()
            val ids = (LiveStreamStatus.lastItemId + 1 to maxId).take(MaxPerTick).toList
            if (ids.nonEmpty) {
              val futures = ids.map { id =>
                Pool.submit(new java.util.concurrent.Callable[Option[(Long, JsonNode)]] {
                  override def call(): Option[(Long, JsonNode)] =
                    getJson(s"/item/$id.json").filter(_.path("type").asText("") == "comment")
                      .filter(n => n.path("text").asText("").trim.nonEmpty).map(n => (id, n))
                })
              }
              futures.foreach { f =>
                try f.get(10, TimeUnit.SECONDS).foreach { case (_, n) =>
                  val by = n.path("by").asText("anonymous")
                  val parent = n.path("parent").asLong()
                  val raw = java.util.regex.Pattern.compile("<[^>]+>").matcher(n.path("text").asText("")).replaceAll(" ").trim
                  publish("hn_" + by, s"HN_$parent", lexicalRating(raw), raw, "", "hackernews")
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
        try Thread.sleep(PollIntervalMs) catch { case _: InterruptedException => Thread.currentThread().interrupt() }
      }
    }
  }

  def main(args: Array[String]): Unit = {
    println(s"starting live stream producer ($Source), press Ctrl+C to stop")
    start()
    try while (true) {
      Thread.sleep(5000)
      println(LiveStreamStatus.toJson)
    } finally stop()
  }
}

object LiveStreamStatus {
  @volatile var running: Boolean = false
  @volatile var startedAt: Long = 0L
  @volatile var polled: Long = 0L
  @volatile var sent: Long = 0L
  @volatile var lastItemId: Long = 0L
  @volatile var polls: Long = 0L
  @volatile var lastEventAt: Long = 0L
  @volatile var lastError: String = ""
  val source: String = sys.env.getOrElse("LIVE_SOURCE", "wikimedia").toLowerCase

  def toJson: String = {
    val n = new ObjectMapper().createObjectNode()
    n.put("source", source)
    n.put("running", running)
    n.put("started_at", startedAt)
    n.put("items_polled", polled)
    n.put("events_sent", sent)
    n.put("last_item_id", lastItemId)
    n.put("polls", polls)
    n.put("last_event_at", lastEventAt)
    val elapsed = if (running && startedAt > 0) (System.currentTimeMillis() - startedAt) / 1000.0 else 0.0
    n.put("events_per_sec", if (elapsed > 0) (sent / elapsed).toDouble else 0.0)
    n.put("last_error", lastError)
    n.put("topic", StreamProducer.Topic)
    new ObjectMapper().writeValueAsString(n)
  }
}
