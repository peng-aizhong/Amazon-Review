package com.amazonreviews.controller

import com.amazonreviews.entity.ApiResponse
import com.amazonreviews.service.HiveService
import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import com.fasterxml.jackson.databind.node.{ArrayNode, ObjectNode}
import org.springframework.web.bind.annotation._

/**
 * 商品对比分析 API：
 *   GET /api/data/compare?asin1=xxx&asin2=yyy
 * 汇总两个商品的基础信息、风险指标、聚类归属、评分分布和月度评论趋势。
 */
@RestController
@RequestMapping(Array("/api/data"))
class CompareController(hive: HiveService) {

  private val mapper = new ObjectMapper()

  private def safeAsin(value: String): String = {
    val s = Option(value).getOrElse("").trim.toUpperCase
    if (!s.matches("[A-Za-z0-9]{5,20}")) throw new IllegalArgumentException("ASIN 格式不合法")
    s
  }

  private def q(sql: String): List[Map[String, String]] =
    try hive.query(sql) catch {
      case e: Throwable =>
        System.err.println(s"[compare] $sql -> ${e.getMessage}")
        Nil
    }

  private def rowNode(m: Map[String, String]): ObjectNode = {
    val o = mapper.createObjectNode()
    m.foreach { case (k, v) => if (v == null) o.putNull(k) else o.put(k, v) }
    o
  }

  private def arrNode(rows: List[Map[String, String]]): ArrayNode = {
    val a = mapper.createArrayNode()
    rows.foreach(r => a.add(rowNode(r)))
    a
  }

  private def product(asin: String): ObjectNode = {
    val rows = q(
      s"""SELECT parent_asin, title, main_category, average_rating, rating_number, price, store
         |FROM products WHERE parent_asin='$asin' LIMIT 1""".stripMargin)
    val base = rows.headOption.getOrElse(Map("parent_asin" -> asin))
    val fixed =
      if (base.get("title").exists(v => v != null && v.nonEmpty)) base
      else base + ("title" -> hive.titleOf(asin))
    rowNode(fixed)
  }

  private def risk(asin: String): ObjectNode = {
    val rows = q(
      s"""SELECT parent_asin, product_title, risk_level, product_risk_score,
         |  low_rating_ratio, anomaly_ratio, duplicate_ratio, user_risk_ratio,
         |  burst_score, risk_reason, review_count, avg_rating
         |FROM product_risk_results WHERE parent_asin='$asin' LIMIT 1""".stripMargin)
    rowNode(rows.headOption.getOrElse(Map.empty[String, String]))
  }

  private def cluster(asin: String): ObjectNode = {
    val rows = q(
      s"""SELECT cluster_id, cluster_label, review_count, avg_rating, low_rating_ratio
         |FROM product_clusters WHERE parent_asin='$asin' LIMIT 1""".stripMargin)
    rowNode(rows.headOption.getOrElse(Map.empty[String, String]))
  }

  private def ratingDist(asin: String): ArrayNode = arrNode(q(
    s"""SELECT CAST(rating AS INT) AS rating, COUNT(*) AS cnt
       |FROM reviews WHERE parent_asin='$asin'
       |GROUP BY CAST(rating AS INT) ORDER BY rating""".stripMargin))

  private def trend(asin: String): ArrayNode = arrNode(q(
    s"""SELECT target_month, actual_review_count, predicted_persistence,
       |  predicted_moving_average, predicted_linear, predicted_random_forest, prediction_type
       |FROM product_trend_predictions WHERE parent_asin='$asin'
       |ORDER BY target_month LIMIT 60""".stripMargin))

  @GetMapping(Array("/product/detail"))
  def productDetail(@RequestParam(name = "asin", required = false) asin: String): String = {
    try {
      val a = safeAsin(asin)
      val root = mapper.createObjectNode()
      root.put("asin", a)
      root.set[JsonNode]("product", product(a))
      root.set[JsonNode]("risk", risk(a))
      root.set[JsonNode]("cluster", cluster(a))
      root.set[JsonNode]("rating_dist", ratingDist(a))
      root.set[JsonNode]("trend", trend(a))
      val reviews = q(
        s"""SELECT user_id, rating, review_date, helpful_vote, verified_purchase, title,
           |  LEFT(text, 300) AS text_preview
           |FROM reviews WHERE parent_asin='$a'
           |ORDER BY CAST(helpful_vote AS BIGINT) DESC LIMIT 5""".stripMargin)
      root.set[JsonNode]("reviews", arrNode(reviews))
      ApiResponse.ok(mapper.writeValueAsString(root))
    } catch {
      case e: Throwable =>
        ApiResponse.err(400, Option(e.getMessage).getOrElse(e.getClass.getSimpleName))
    }
  }

  @GetMapping(Array("/compare"))
  def compare(@RequestParam(name = "asin1", required = false) asin1: String,
              @RequestParam(name = "asin2", required = false) asin2: String): String = {
    try {
      val a1 = safeAsin(asin1)
      val a2 = safeAsin(asin2)
      if (a1 == a2) return ApiResponse.err(400, "请选择两个不同的商品进行对比")
      val root = mapper.createObjectNode()
      root.put("asin1", a1)
      root.put("asin2", a2)
      root.set[JsonNode]("product1", product(a1))
      root.set[JsonNode]("product2", product(a2))
      root.set[JsonNode]("risk1", risk(a1))
      root.set[JsonNode]("risk2", risk(a2))
      root.set[JsonNode]("cluster1", cluster(a1))
      root.set[JsonNode]("cluster2", cluster(a2))
      root.set[JsonNode]("rating_dist1", ratingDist(a1))
      root.set[JsonNode]("rating_dist2", ratingDist(a2))
      root.set[JsonNode]("trend1", trend(a1))
      root.set[JsonNode]("trend2", trend(a2))
      ApiResponse.ok(mapper.writeValueAsString(root))
    } catch {
      case e: Throwable =>
        ApiResponse.err(400, Option(e.getMessage).getOrElse(e.getClass.getSimpleName))
    }
  }
}
