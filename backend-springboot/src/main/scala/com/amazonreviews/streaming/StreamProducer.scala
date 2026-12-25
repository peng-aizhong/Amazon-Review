package com.amazonreviews.streaming

import java.util.Properties

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.kafka.clients.producer.{KafkaProducer, ProducerConfig, ProducerRecord}

/**
 * 共享 Kafka 生产者：供实时评论上报（POST /api/stream/review）与 HN 实时流生产者复用。
 * 与 ReplayProducer 写入同一 topic，消息字段完全兼容 FlinkAlertJob。
 */
object StreamProducer {
  val Topic: String = "amazon-reviews-replay"
  val Bootstrap: String =
    sys.env.getOrElse("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

  private val mapper = new ObjectMapper()

  @volatile private var producer: KafkaProducer[String, String] = _

  private def instance(): KafkaProducer[String, String] = {
    if (producer == null) synchronized {
      if (producer == null) {
        val props = new Properties()
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, Bootstrap)
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
          "org.apache.kafka.common.serialization.StringSerializer")
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
          "org.apache.kafka.common.serialization.StringSerializer")
        props.put(ProducerConfig.ACKS_CONFIG, "all")
        props.put(ProducerConfig.RETRIES_CONFIG, "3")
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true")
        props.put(ProducerConfig.LINGER_MS_CONFIG, "50")
        producer = new KafkaProducer[String, String](props)
      }
    }
    producer
  }

  /** 构造与 FlinkAlertJob 兼容的事件 JSON；event_timestamp 为真实到达时刻（毫秒）。 */
  def buildEvent(
      userId: String, parentAsin: String, rating: Double,
      text: String, title: String = "", source: String = "manual"): String = {
    val now = System.currentTimeMillis()
    val n = mapper.createObjectNode()
    n.put("user_id", userId)
    n.put("parent_asin", parentAsin)
    n.put("rating", rating)
    n.put("text", text)
    n.put("title", title)
    n.put("timestamp", now)
    n.put("event_timestamp", now)
    n.put("original_timestamp", now)
    n.put("helpful_vote", 0)
    n.put("verified_purchase", true)
    n.put("review_date", java.time.Instant.ofEpochMilli(now).toString.substring(0, 10))
    n.put("source", source)
    mapper.writeValueAsString(n)
  }

  def send(parentAsin: String, json: String): Boolean = {
    try {
      instance().send(new ProducerRecord[String, String](Topic, parentAsin, json)).get()
      true
    } catch {
      case e: Exception =>
        System.err.println(s"[stream] Kafka send failed: ${e.getMessage}")
        false
    }
  }

  def close(): Unit = synchronized {
    if (producer != null) {
      try producer.close() catch { case _: Exception => }
      producer = null
    }
  }
}
