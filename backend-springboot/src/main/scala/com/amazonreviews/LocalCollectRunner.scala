package com.amazonreviews

import com.amazonreviews.service.CollectService
import org.apache.spark.sql.SparkSession

/**
 * 本地直接运行数据采集与处理的入口（IDEA 中右键 Run 'LocalCollectRunner' 即可）。
 *
 * 等价后端 POST /api/collect/start：调用 CollectService.runCollection()，
 * 从 Hugging Face 下载 Electronics 评论与元数据，输出到
 * D:\AmazonReviews\data\collect\raw 与 processed，并生成统一 review_id。
 * 产出文件齐全时会返回 skipped，不会覆盖已有数据。
 *
 * IDEA Run Configuration:
 *   Main class: com.amazonreviews.LocalCollectRunner
 *   VM options: 见 pom.xml spring-boot-maven-plugin 的 --add-opens 参数
 *   （若仅使用 in-memory catalog，可不设 AMAZON_USE_HIVE）
 */
object LocalCollectRunner {
  def main(args: Array[String]): Unit = {
    System.setProperty("java.net.preferIPv4Stack", "true")
    val spark = SparkSession.builder()
      .master("local[*]")
      .appName("amazon-reviews-collect-local")
      .config("spark.sql.catalogImplementation", "in-memory")
      .config("spark.sql.shuffle.partitions", "8")
      .config("spark.local.dir", "D:\\AmazonReviews\\data\\spark-tmp")
      .config("spark.driver.host", "localhost")
      .config("spark.ui.enabled", "false")
      .config("spark.sql.session.timeZone", "UTC")
      .getOrCreate()
    try {
      val result = new CollectService(spark).runCollection()
      println(s"[collect-local] result=$result")
    } finally {
      spark.stop()
    }
  }
}
