package com.amazonreviews.streaming

import java.time.Duration
import java.util.Properties

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.kafka.clients.producer.{KafkaProducer, ProducerConfig, ProducerRecord}
import org.apache.spark.sql.SparkSession

/**
 * 实验八-A：Kafka 历史评论回放生产者。
 *
 *  从 Hive/Parquet 读取 reviews_clean，按 timestamp 排序，转 JSON 写入 Kafka Topic。
 *  演示允许加速回放（REPLAY_RATE 条/秒）。
 *
 * 运行：POST /api/jobs/run?job=replay_producer  或 IDE Run main
 */
object ReplayProducer {

  val Topic: String = "amazon-reviews-replay"
  val Bootstrap: String =
    sys.env.getOrElse("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

  def run(spark: SparkSession, ratePerSec: Int = 2000, maxMessages: Int = 500000): String = {
    spark.sql("USE amazon_reviews")
    val rows = spark.sql(
      """SELECT user_id, parent_asin, rating, text, title, timestamp,
        |  helpful_vote, verified_purchase, review_date
        |FROM reviews ORDER BY timestamp LIMIT $maxMessages""".stripMargin
        .replace("$maxMessages", maxMessages.toString))
      .collect()

    val props = new Properties()
    props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, Bootstrap)
    props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
      "org.apache.kafka.common.serialization.StringSerializer")
    props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
      "org.apache.kafka.common.serialization.StringSerializer")
    props.put(ProducerConfig.ACKS_CONFIG, "1")
    props.put(ProducerConfig.LINGER_MS_CONFIG, "50")
    val producer = new KafkaProducer[String, String](props)
    val mapper = new ObjectMapper()

    var sent = 0
    var batchStart = System.currentTimeMillis()
    val start = System.currentTimeMillis()
    try {
      rows.foreach { r =>
        val obj = mapper.createObjectNode()
        obj.put("user_id", r.getAs[String]("user_id"))
        obj.put("parent_asin", r.getAs[String]("parent_asin"))
        obj.put("rating", r.getAs[Double]("rating"))
        obj.put("text", Option(r.getAs[String]("text")).getOrElse(""))
        obj.put("title", Option(r.getAs[String]("title")).getOrElse(""))
        val ts = r.getAs[Long]("timestamp")
        obj.put("timestamp", ts)
        obj.put("event_timestamp", start + sent * 5L)
        obj.put("original_timestamp", ts)
        obj.put("helpful_vote", r.getAs[Long]("helpful_vote"))
        obj.put("verified_purchase", r.getAs[Boolean]("verified_purchase"))
        obj.put("review_date", r.getAs[String]("review_date"))
        val key = r.getAs[String]("parent_asin")
        producer.send(new ProducerRecord[String, String](Topic, key, mapper.writeValueAsString(obj)))
        sent += 1
        // 按批次限速：每 ratePerSec 条约 1 秒
        if (sent % ratePerSec == 0) {
          producer.flush()
          val elapsed = System.currentTimeMillis() - batchStart
          val sleepMs = 1000L - elapsed
          if (sleepMs > 0) Thread.sleep(sleepMs)
          batchStart = System.currentTimeMillis()
        }
      }
      producer.flush()
    } finally producer.close()

    val secs = (System.currentTimeMillis() - start) / 1000.0
    s"replay done: sent=$sent to $Topic in ${secs}s (~${(sent / math.max(secs, 0.001)).toInt}/s)"
  }

  def main(args: Array[String]): Unit = {
    val spark = LocalSparkBridge.get()
    try println(run(spark)) finally spark.stop()
  }
}

object LocalSparkBridge {
  def get(): SparkSession = com.amazonreviews.spark.LocalSpark.get("replay-producer")
}
