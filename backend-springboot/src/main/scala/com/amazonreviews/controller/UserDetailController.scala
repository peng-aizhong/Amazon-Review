package com.amazonreviews.controller

import com.amazonreviews.entity.ApiResponse
import com.amazonreviews.service.HiveService
import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import com.fasterxml.jackson.databind.node.{ArrayNode, ObjectNode}
import org.springframework.web.bind.annotation._

/**
 * 用户画像详情 API：
 *   GET /api/data/user/detail?user_id=xxx
 * 汇总用户基础特征、异常行为评估、图度数、评分分布和最近评论。
 */
@RestController
@RequestMapping(Array("/api/data"))
class UserDetailController(hive: HiveService) {

  private val mapper = new ObjectMapper()

  private def safeUserId(value: String): String = {
    val s = Option(value).getOrElse("").trim
    if (!s.matches("[A-Za-z0-9_-]{3,64}")) throw new IllegalArgumentException("user_id 格式不合法")
    s
  }

  private def q(sql: String): List[Map[String, String]] =
    try hive.query(sql) catch {
      case e: Throwable =>
        System.err.println(s"[user-detail] ${e.getMessage}")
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

  @GetMapping(Array("/user/detail"))
  def userDetail(@RequestParam(name = "user_id", required = false) userId: String): String = {
    try {
      val uid = safeUserId(userId)
      val root = mapper.createObjectNode()
      root.put("user_id", uid)

      val profile = q(
        s"""SELECT user_id, review_count, avg_rating, rating_variance, low_rating_count,
           |  high_rating_count, first_timestamp, last_timestamp
           |FROM v_user_features WHERE user_id='$uid' LIMIT 1""".stripMargin)
      root.set[JsonNode]("profile", if (profile.nonEmpty) rowNode(profile.head) else mapper.createObjectNode())

      val anomaly = q(
        s"""SELECT user_id, review_count, avg_rating, rating_variance, product_count,
           |  review_frequency, short_interval_count, user_risk_score, anomaly_reason, anomaly_level
           |FROM user_anomaly_results WHERE user_id='$uid' LIMIT 1""".stripMargin)
      root.set[JsonNode]("anomaly", if (anomaly.nonEmpty) rowNode(anomaly.head) else mapper.createObjectNode())

      val degree = q(
        s"""SELECT degree FROM graph_node_results
           |WHERE node_type='user' AND node_name='$uid' LIMIT 1""".stripMargin)
      root.put("degree", degree.headOption.flatMap(_.get("degree")).getOrElse("0"))

      val ratingDist = q(
        s"""SELECT CAST(rating AS INT) AS rating, COUNT(*) AS cnt
           |FROM reviews WHERE user_id='$uid'
           |GROUP BY CAST(rating AS INT) ORDER BY rating""".stripMargin)
      root.set[JsonNode]("rating_dist", arrNode(ratingDist))

      val reviews = q(
        s"""SELECT r.parent_asin, COALESCE(p.title, r.parent_asin) AS product_title,
           |  r.rating, r.review_date, r.helpful_vote, r.verified_purchase, r.title AS review_title,
           |  LEFT(r.text, 240) AS text_preview
           |FROM reviews r LEFT JOIN products p ON r.parent_asin = p.parent_asin
           |WHERE r.user_id='$uid'
           |ORDER BY r.timestamp DESC LIMIT 20""".stripMargin)
      root.set[JsonNode]("reviews", arrNode(reviews))

      ApiResponse.ok(mapper.writeValueAsString(root))
    } catch {
      case e: Throwable =>
        ApiResponse.err(400, Option(e.getMessage).getOrElse(e.getClass.getSimpleName))
    }
  }
}
