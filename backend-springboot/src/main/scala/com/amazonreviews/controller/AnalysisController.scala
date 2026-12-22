package com.amazonreviews.controller

import com.amazonreviews.entity.ApiResponse
import com.amazonreviews.service.HiveService
import org.springframework.web.bind.annotation._

/**
 * 分析结果真实数据 API（供前端各页面）。
 * 一律返回商品名称 product_title，用户展示短 ID。
 */
@RestController
@RequestMapping(Array("/api/data"))
class AnalysisController(hive: HiveService) {

  private def ok(items: List[Map[String, String]]): String =
    ApiResponse.ok("[" + items.map(rowJson).mkString(",") + "]")

  private def rowJson(m: Map[String, String]): String =
    "{" + m.toSeq.sortBy(_._1).map { case (k, v) =>
      "\"" + k + "\":" + ApiResponse.str(v)
    }.mkString(",") + "}"

  private def q(sql: String): List[Map[String, String]] =
    try hive.query(sql).map(decorate) catch {
      case e: Exception => println(s"[data] $sql -> ${e.getMessage}"); Nil
    }

  /** 补商品名称、短用户 ID */
  private def decorate(r: Map[String, String]): Map[String, String] = {
    var m = r
    r.get("parent_asin").foreach { a =>
      if (a != null && a.nonEmpty) m += ("product_title" -> hive.titleOf(a))
    }
    r.get("user_id").foreach { u =>
      if (u != null && u.nonEmpty)
        m += ("user_label" -> (if (u.length > 12) u.take(10) + "…" else u))
    }
    m
  }

  // ---------- 总览 ----------
  @GetMapping(Array("/overview"))
  def overview(): String = {
    def cnt(sql: String): String =
      try hive.query(sql).headOption.flatMap(r => r.values.headOption).getOrElse("0")
      catch { case _: Exception => "0" }
    val risk = q("SELECT risk_level, COUNT(*) cnt FROM product_risk_results GROUP BY risk_level")
    val anom = q("SELECT anomaly_level, COUNT(*) cnt FROM review_anomaly_results GROUP BY anomaly_level")
    val years = q("SELECT period, review_count FROM review_time_statistics WHERE granularity='year' ORDER BY period")
    ApiResponse.ok(ApiResponse.obj(
      ("total_reviews", ApiResponse.str(cnt("SELECT COUNT(*) cnt FROM reviews"))),
      ("total_products", ApiResponse.str(cnt("SELECT COUNT(*) cnt FROM products"))),
      ("total_users", ApiResponse.str(cnt("SELECT COUNT(*) cnt FROM user_statistics"))),
      ("anomaly_total", ApiResponse.str(cnt("SELECT COUNT(*) cnt FROM review_anomaly_results WHERE anomaly_level IN ('high','medium')"))),
      ("dup_total", ApiResponse.str(cnt("SELECT COUNT(*) cnt FROM duplicate_review_pairs"))),
      ("risk_high", ApiResponse.str(cnt("SELECT COUNT(*) cnt FROM product_risk_results WHERE risk_level='high'"))),
      ("risk_dist", "[" + risk.map(rowJson).mkString(",") + "]"),
      ("anomaly_dist", "[" + anom.map(rowJson).mkString(",") + "]"),
      ("yearly", "[" + years.map(rowJson).mkString(",") + "]")
    ))
  }

  // ---------- 实验一 统计 ----------
  @GetMapping(Array("/stats/rating"))
  def statsRating(): String = ok(q(
    "SELECT rating_bucket, review_count, ratio FROM review_rating_statistics WHERE scope='all' AND rating_bucket <> 'all'"))

  @GetMapping(Array("/stats/text"))
  def statsText(): String = ok(q(
    "SELECT * FROM review_text_statistics WHERE scope='all'"))

  @GetMapping(Array("/stats/text-by-rating"))
  def statsTextByRating(): String = ok(q(
    "SELECT rating, review_count, text_length_mean, text_length_p25, text_length_p50, text_length_p75 FROM review_text_statistics WHERE scope='by_rating' ORDER BY rating"))

  @GetMapping(Array("/stats/time"))
  def statsTime(): String = ok(q(
    "SELECT period, review_count, avg_rating, low_rating_ratio FROM review_time_statistics WHERE granularity='month' ORDER BY period"))

  @GetMapping(Array("/stats/top-products"))
  def statsTopProducts(): String = ok(q(
    """SELECT p.parent_asin, p.review_count, p.avg_rating, p.low_rating_ratio,
      |  COALESCE(pr.title, p.parent_asin) product_title
      |FROM product_statistics p LEFT JOIN products pr ON p.parent_asin = pr.parent_asin
      |ORDER BY CAST(p.review_count AS INT) DESC LIMIT 10""".stripMargin))

  @GetMapping(Array("/stats/user-tail"))
  def statsUserTail(): String = ok(q(
    """SELECT CASE
      |  WHEN CAST(review_count AS INT)=1 THEN '1'
      |  WHEN CAST(review_count AS INT)=2 THEN '2'
      |  WHEN CAST(review_count AS INT)<=5 THEN '3-5'
      |  WHEN CAST(review_count AS INT)<=10 THEN '6-10'
      |  WHEN CAST(review_count AS INT)<=20 THEN '11-20'
      |  WHEN CAST(review_count AS INT)<=50 THEN '21-50'
      |  ELSE '50+' END bucket, COUNT(*) cnt
      |FROM user_statistics GROUP BY 1""".stripMargin))

  // ---------- 实验二 异常 ----------
  @GetMapping(Array("/anomaly/dist"))
  def anomalyDist(): String = ok(q(
    "SELECT anomaly_level, COUNT(*) cnt FROM review_anomaly_results GROUP BY anomaly_level"))

  @GetMapping(Array("/anomaly/reasons"))
  def anomalyReasons(): String = ok(q(
    """SELECT reason, COUNT(*) cnt FROM (
      |  SELECT explode(split(anomaly_reason, '[|]')) reason FROM review_anomaly_results
      |) t WHERE reason <> '' GROUP BY reason ORDER BY cnt DESC LIMIT 8""".stripMargin))

  @GetMapping(Array("/anomaly/list"))
  def anomalyList(@RequestParam(name = "level", required = false) level: String): String = {
    val cond = Option(level).filter(_.nonEmpty)
      .map(l => s" WHERE a.anomaly_level='${l.replace("'", "")}'").getOrElse("")
    ok(q(
      s"""SELECT a.review_id, a.user_id, a.parent_asin, a.rating, a.review_date,
         |  ROUND(a.anomaly_score,4) anomaly_score, a.anomaly_level, a.anomaly_reason,
         |  COALESCE(p.title, a.parent_asin) product_title
         |FROM review_anomaly_results a LEFT JOIN products p ON a.parent_asin=p.parent_asin
         |$cond ORDER BY a.anomaly_score DESC LIMIT 20""".stripMargin))
  }

  // ---------- 实验三 重复 ----------
  @GetMapping(Array("/duplicate/summary"))
  def dupSummary(): String = {
    val byMethod = q(
      "SELECT similarity_method, COUNT(*) cnt, AVG(similarity) avg_sim FROM duplicate_review_pairs GROUP BY similarity_method")
    val simDist = q(
      """SELECT CASE
        |  WHEN CAST(similarity AS DOUBLE)<0.8 THEN '0.75-0.8'
        |  WHEN CAST(similarity AS DOUBLE)<0.85 THEN '0.8-0.85'
        |  WHEN CAST(similarity AS DOUBLE)<0.9 THEN '0.85-0.9'
        |  WHEN CAST(similarity AS DOUBLE)<0.95 THEN '0.9-0.95'
        |  ELSE '0.95-1.0' END bucket, COUNT(*) cnt
        |FROM duplicate_review_pairs GROUP BY 1""".stripMargin)
    ApiResponse.ok(ApiResponse.obj(
      ("by_method", "[" + byMethod.map(rowJson).mkString(",") + "]"),
      ("sim_dist", "[" + simDist.map(rowJson).mkString(",") + "]")))
  }

  @GetMapping(Array("/duplicate/list"))
  def dupList(@RequestParam(name = "method", required = false) method: String): String = {
    val cond = Option(method).filter(_.nonEmpty)
      .map(m => s" WHERE d.similarity_method='${m.replace("'", "")}'").getOrElse("")
    // 各方法取样，避免全被 sha1=1.0 占屏
    val sha1 = q(
      s"""SELECT d.review_id_1, d.user_id_1, d.user_id_2, d.parent_asin_1,
         |  CAST(d.timestamp_1 AS STRING) timestamp_1, CAST(d.timestamp_2 AS STRING) timestamp_2,
         |  ROUND(d.similarity,4) similarity, d.similarity_method,
         |  COALESCE(p1.title, d.parent_asin_1) product_title_1,
         |  COALESCE(p2.title, d.parent_asin_2) product_title_2,
         |  d.text_1, d.text_2
         |FROM duplicate_review_pairs d
         |LEFT JOIN products p1 ON d.parent_asin_1=p1.parent_asin
         |LEFT JOIN products p2 ON d.parent_asin_2=p2.parent_asin
         |$cond ORDER BY d.similarity DESC LIMIT 15""".stripMargin)
    val near = q(
      """SELECT d.review_id_1, d.user_id_1, d.user_id_2, d.parent_asin_1,
        |  CAST(d.timestamp_1 AS STRING) timestamp_1, CAST(d.timestamp_2 AS STRING) timestamp_2,
        |  ROUND(d.similarity,4) similarity, d.similarity_method,
        |  COALESCE(p1.title, d.parent_asin_1) product_title_1,
        |  COALESCE(p2.title, d.parent_asin_2) product_title_2,
        |  d.text_1, d.text_2
        |FROM duplicate_review_pairs d
        |LEFT JOIN products p1 ON d.parent_asin_1=p1.parent_asin
        |LEFT JOIN products p2 ON d.parent_asin_2=p2.parent_asin
        |WHERE d.similarity_method <> 'sha1' AND CAST(d.similarity AS DOUBLE) < 0.999
        |ORDER BY d.similarity DESC LIMIT 15""".stripMargin)
    val items = if (cond.nonEmpty) sha1 else (near ++ sha1).distinct.take(20)
    ok(items)
  }

  // ---------- 实验四 用户 ----------
  @GetMapping(Array("/users/anomaly"))
  def usersAnomaly(): String = ok(q(
    """SELECT user_id, review_count, avg_rating, rating_variance, product_count,
      |  review_frequency, short_interval_count, user_risk_score, anomaly_reason, anomaly_level
      |FROM user_anomaly_results
      |ORDER BY CAST(user_risk_score AS DOUBLE) DESC LIMIT 20""".stripMargin))

  @GetMapping(Array("/users/level-dist"))
  def usersLevel(): String = ok(q(
    "SELECT anomaly_level, COUNT(*) cnt FROM user_anomaly_results GROUP BY anomaly_level"))

  // ---------- 实验五 图 ----------
  // 图分析查询很重（多次 JOIN/全表扫），结果来自历史批次，缓存 10 分钟
  @volatile private var graphCache: (Long, String) = (0L, "")
  private val GraphCacheTtlMs = 10L * 60 * 1000

  @GetMapping(Array("/graph/overview"))
  def graphOverview(): String = {
    val now = System.currentTimeMillis()
    val (ts, cached) = graphCache
    if (cached.nonEmpty && now - ts < GraphCacheTtlMs) return cached
    val result = buildGraphOverview()
    graphCache = (now, result)
    result
  }

  private def buildGraphOverview(): String = {
    val nodeDist = q("SELECT node_type, COUNT(*) cnt FROM graph_node_results GROUP BY node_type")
    val topComm = q(
      """SELECT community_id, user_count, product_count, total_nodes,
        |  avg_product_rating, low_rating_ratio
        |FROM graph_community_results
        |ORDER BY CAST(total_nodes AS INT) DESC LIMIT 8""".stripMargin)
    val mixedComm = q(
      """SELECT community_id, user_count, product_count, total_nodes,
        |  avg_product_rating, low_rating_ratio
        |FROM graph_community_results
        |WHERE CAST(user_count AS INT) > 0 AND CAST(product_count AS INT) > 0
        |ORDER BY CAST(total_nodes AS INT) DESC LIMIT 8""".stripMargin)
    val typeDist = q(
      """SELECT CASE
        |  WHEN CAST(user_count AS INT)=0 THEN '纯商品社区'
        |  WHEN CAST(product_count AS INT)=0 THEN '纯用户社区'
        |  ELSE '用户商品混合' END typ, COUNT(*) cnt
        |FROM graph_community_results GROUP BY 1""".stripMargin)
    val sizeDist = q(
      """SELECT CASE
        |  WHEN CAST(total_nodes AS INT) >= 1000 THEN 'A 1000+'
        |  WHEN CAST(total_nodes AS INT) >= 100 THEN 'B 100-999'
        |  WHEN CAST(total_nodes AS INT) >= 10 THEN 'C 10-99'
        |  ELSE 'D <10' END sz, COUNT(*) cnt
        |FROM graph_community_results GROUP BY 1""".stripMargin)
    val userDeg = q(
      """SELECT degree, COUNT(*) cnt FROM graph_node_results
        |WHERE node_type='user' GROUP BY degree
        |ORDER BY CAST(degree AS INT) LIMIT 12""".stripMargin)
    val prodDeg = q(
      """SELECT degree, COUNT(*) cnt FROM graph_node_results
        |WHERE node_type='product' GROUP BY degree
        |ORDER BY CAST(degree AS INT) LIMIT 12""".stripMargin)
    // 图拓扑 × 风险联动：按评论次数分桶看风险分
    val riskByDeg = q(
      """SELECT CASE
        |  WHEN CAST(n.degree AS INT)=1 THEN 'A 只评1次'
        |  WHEN CAST(n.degree AS INT)<=3 THEN 'B 评2-3次'
        |  ELSE 'C 评4次+' END deg_bucket,
        |  COUNT(*) user_cnt,
        |  ROUND(AVG(CAST(u.user_risk_score AS DOUBLE)),4) avg_risk,
        |  SUM(CASE WHEN u.anomaly_level <> 'normal' THEN 1 ELSE 0 END) anom_cnt
        |FROM graph_node_results n JOIN user_anomaly_results u ON n.node_name = u.user_id
        |WHERE n.node_type='user'
        |GROUP BY CASE
        |  WHEN CAST(n.degree AS INT)=1 THEN 'A 只评1次'
        |  WHEN CAST(n.degree AS INT)<=3 THEN 'B 评2-3次'
        |  ELSE 'C 评4次+' END""".stripMargin)
    val highRiskDeg = q(
      """SELECT CASE WHEN u.anomaly_level='normal' THEN 'A 正常用户' ELSE 'B 高风险用户' END utype,
        |  COUNT(*) cnt, ROUND(AVG(CAST(n.degree AS INT)),3) avg_degree
        |FROM graph_node_results n JOIN user_anomaly_results u ON n.node_name = u.user_id
        |WHERE n.node_type='user'
        |GROUP BY CASE WHEN u.anomaly_level='normal' THEN 'A 正常用户' ELSE 'B 高风险用户' END""".stripMargin)

    // 混合社区成员（依赖 graph_node_community，作业未重跑时降级为空）
    val mixedDetail =
      try {
        q("""SELECT nc.community_id, nc.node_type, nc.node_name,
          |  COALESCE(p.title, nc.node_name) display_name
          |FROM graph_node_community nc
          |LEFT JOIN products p ON nc.node_name = p.parent_asin
          |WHERE nc.node_type='product'
          |  AND nc.community_id IN (
          |    SELECT community_id FROM graph_community_results
          |    WHERE CAST(user_count AS INT)>0 AND CAST(product_count AS INT)>0)""".stripMargin)
      } catch { case _: Throwable => Nil }
    val commRisk = try {
      q("""SELECT nc.community_id,
        |  COUNT(*) user_cnt,
        |  SUM(CASE WHEN u.anomaly_level <> 'normal' THEN 1 ELSE 0 END) anom_cnt
        |FROM graph_node_community nc
        |JOIN user_anomaly_results u ON nc.node_name = u.user_id
        |WHERE nc.node_type='user'
        |GROUP BY nc.community_id
        |HAVING SUM(CASE WHEN u.anomaly_level <> 'normal' THEN 1 ELSE 0 END) > 0
        |ORDER BY anom_cnt DESC LIMIT 10""".stripMargin)
    } catch { case _: Throwable => Nil }

    ApiResponse.ok(ApiResponse.obj(
      ("nodes", "[" + nodeDist.map(rowJson).mkString(",") + "]"),
      ("edges", hive.query("SELECT COUNT(*) cnt FROM graph_edge_results").headOption.flatMap(_.get("cnt")).getOrElse("0")),
      ("communities", hive.query("SELECT COUNT(*) cnt FROM graph_community_results").headOption.flatMap(_.get("cnt")).getOrElse("0")),
      ("top_communities", "[" + topComm.map(rowJson).mkString(",") + "]"),
      ("mixed_communities", "[" + mixedComm.map(rowJson).mkString(",") + "]"),
      ("type_dist", "[" + typeDist.map(rowJson).mkString(",") + "]"),
      ("size_dist", "[" + sizeDist.map(rowJson).mkString(",") + "]"),
      ("user_degree_dist", "[" + userDeg.map(rowJson).mkString(",") + "]"),
      ("product_degree_dist", "[" + prodDeg.map(rowJson).mkString(",") + "]"),
      ("risk_by_degree", "[" + riskByDeg.map(rowJson).mkString(",") + "]"),
      ("high_risk_degree", "[" + highRiskDeg.map(rowJson).mkString(",") + "]"),
      ("mixed_detail", "[" + mixedDetail.map(rowJson).mkString(",") + "]"),
      ("comm_risk", "[" + commRisk.map(rowJson).mkString(",") + "]")))
  }

  // ---------- 实验六 风险 ----------
  @GetMapping(Array("/risk/dist"))
  def riskDist(): String = ok(q(
    "SELECT risk_level, COUNT(*) cnt FROM product_risk_results GROUP BY risk_level"))

  @GetMapping(Array("/risk/top"))
  def riskTop(): String = ok(q(
    """SELECT parent_asin, product_title, review_count, avg_rating,
      |  ROUND(product_risk_score,4) product_risk_score, risk_level, risk_reason
      |FROM product_risk_results ORDER BY CAST(product_risk_score AS DOUBLE) DESC LIMIT 10""".stripMargin))

  @GetMapping(Array("/risk/list"))
  def riskList(@RequestParam(name = "level", required = false) level: String): String = {
    val cond = Option(level).filter(_.nonEmpty)
      .map(l => s" WHERE risk_level='${l.replace("'", "")}'").getOrElse("")
    ok(q(
      s"""SELECT parent_asin, product_title, review_count, avg_rating, low_rating_ratio,
         |  anomaly_ratio, duplicate_ratio, user_risk_ratio, burst_score,
         |  ROUND(product_risk_score,4) product_risk_score, risk_level, risk_reason
         |FROM product_risk_results$cond
         |ORDER BY CAST(product_risk_score AS DOUBLE) DESC LIMIT 20""".stripMargin))
  }

  @GetMapping(Array("/risk/detail"))
  def riskDetail(@RequestParam("asin") asin: String): String = {
    val id = asin.replace("'", "")
    ok(q(
      s"""SELECT parent_asin, product_title, review_count, avg_rating, low_rating_ratio,
         |  anomaly_ratio, duplicate_ratio, user_risk_ratio, burst_score,
         |  ROUND(product_risk_score,4) product_risk_score, risk_level, risk_reason
         |FROM product_risk_results WHERE parent_asin='$id' LIMIT 1""".stripMargin))
  }

  // ---------- 实验八 实时预警 ----------
  @GetMapping(Array("/alerts"))
  def alerts(): String = {
    val path = sys.props.getOrElse("flink.alerts.path",
      sys.env.getOrElse("FLINK_ALERTS_PATH",
        "D:\\AmazonReviews\\data\\model_output\\flink_alerts.jsonl"))
    val lines =
      try {
        val src = scala.io.Source.fromFile(path, "UTF-8")
        try src.getLines().toList finally src.close()
      } catch { case _: Exception => Nil }
    val mapper = new com.fasterxml.jackson.databind.ObjectMapper()
    val items = lines.takeRight(30).reverse.map { line =>
      try {
        val n = mapper.readTree(line)
        Map(
          "parent_asin" -> n.path("parent_asin").asText(""),
          "product_title" -> hive.titleOf(n.path("parent_asin").asText("")),
          "window_start" -> n.path("window_start").asLong(0).toString,
          "window_end" -> n.path("window_end").asLong(0).toString,
          "review_count" -> n.path("review_count").asLong(0).toString,
          "avg_rating" -> n.path("avg_rating").asDouble(0).toString,
          "low_rating_ratio" -> n.path("low_rating_ratio").asDouble(0).toString,
          "alert_type" -> n.path("alert_type").asText(""),
          "alert_level" -> n.path("alert_level").asText(""),
          "alert_description" -> n.path("alert_description").asText(""))
      } catch { case _: Exception => Map.empty[String, String] }
    }.filter(_.nonEmpty)
    ApiResponse.ok("[" + items.map(rowJson).mkString(",") + "]")
  }

  // ---------- 实验七 趋势 ----------
  @GetMapping(Array("/trend/metrics"))
  def trendMetrics(): String = {
    // 指标只写在未来预测行上；历史明细行为 NULL，不能 LIMIT 1 误读
    val m = q("""SELECT mae_linear, rmse_linear, mape_linear, mae_rf, rmse_rf, mape_rf
      |FROM product_trend_predictions
      |WHERE prediction_type = 'future_forecast'
      |  AND mae_linear IS NOT NULL LIMIT 1""".stripMargin)
    ApiResponse.ok(m.headOption.map(rowJson).getOrElse("{}"))
  }

  @GetMapping(Array("/trend/series"))
  def trendSeries(@RequestParam("asin") asin: String): String = {
    val id = asin.replace("'", "")
    // 历史测试 + 未来预测都要返回；未来行 priority 靠后但不能被 LIMIT 截断
    ok(q(
      s"""SELECT t.target_month, t.actual_review_count, t.predicted_linear, t.predicted_random_forest,
         |  t.prediction_type,
         |  COALESCE(p.title, t.parent_asin) product_title
         |FROM product_trend_predictions t LEFT JOIN products p ON t.parent_asin=p.parent_asin
         |WHERE t.parent_asin='$id'
         |ORDER BY (CASE WHEN t.prediction_type='future_forecast' THEN 1 ELSE 0 END), t.target_month
         |LIMIT 48""".stripMargin))
  }

  @GetMapping(Array("/trend/top-products"))
  def trendProducts(): String = ok(q(
    """SELECT DISTINCT t.parent_asin, COALESCE(p.title, t.parent_asin) product_title,
      |  SUM(CAST(t.actual_review_count AS DOUBLE)) total_actual
      |FROM product_trend_predictions t LEFT JOIN products p ON t.parent_asin=p.parent_asin
      |GROUP BY t.parent_asin, p.title ORDER BY total_actual DESC LIMIT 10""".stripMargin))
}
