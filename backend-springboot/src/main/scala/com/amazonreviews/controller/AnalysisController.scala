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

  // ---------- 实验四 用户异常行为（基于行为特征的风险识别，无真实标签口径） ----------
  @volatile private var usersOverviewCache: (Long, String) = (0L, "")
  private val UsersCacheTtlMs = 5L * 60 * 1000

  @GetMapping(Array("/users/overview"))
  def usersOverview(): String = {
    val now = System.currentTimeMillis()
    val (ts, cached) = usersOverviewCache
    if (cached.nonEmpty && now - ts < UsersCacheTtlMs) return cached

    // 单次聚合得到全部 KPI / 等级分布 / 证据分层 / 四维均值
    val kpi = q(
      """SELECT COUNT(*) total_users,
        |  SUM(CASE WHEN anomaly_level IN ('low','medium','high') THEN 1 ELSE 0 END) anomaly_candidates,
        |  SUM(CASE WHEN anomaly_level='high' THEN 1 ELSE 0 END) high_cnt,
        |  SUM(CASE WHEN anomaly_level='medium' THEN 1 ELSE 0 END) medium_cnt,
        |  SUM(CASE WHEN anomaly_level='low' THEN 1 ELSE 0 END) low_cnt,
        |  SUM(CASE WHEN anomaly_level='normal' THEN 1 ELSE 0 END) normal_cnt,
        |  SUM(CASE WHEN anomaly_level='insufficient' THEN 1 ELSE 0 END) insufficient_cnt,
        |  SUM(CASE WHEN evidence_level='insufficient' THEN 1 ELSE 0 END) ev_insufficient,
        |  SUM(CASE WHEN evidence_level='low_confidence' THEN 1 ELSE 0 END) ev_low_conf,
        |  SUM(CASE WHEN evidence_level='preliminary' THEN 1 ELSE 0 END) ev_prelim,
        |  SUM(CASE WHEN evidence_level='reliable' THEN 1 ELSE 0 END) ev_reliable,
        |  ROUND(AVG(CASE WHEN evidence_level<>'insufficient' THEN frequency_score END),4) avg_frequency,
        |  ROUND(AVG(CASE WHEN evidence_level<>'insufficient' THEN burst_score END),4) avg_burst,
        |  ROUND(AVG(CASE WHEN evidence_level<>'insufficient' THEN rating_pattern_score END),4) avg_rating_pattern,
        |  ROUND(AVG(CASE WHEN evidence_level<>'insufficient' THEN activity_score END),4) avg_activity,
        |  ROUND(AVG(CASE WHEN evidence_level<>'insufficient' THEN review_count END),2) avg_reviews,
        |  ROUND(AVG(CASE WHEN evidence_level<>'insufficient' THEN product_count END),2) avg_products
        |FROM user_anomaly_results""".stripMargin).headOption.getOrElse(Map.empty[String, String])
    def g(k: String): String = kpi.getOrElse(k, "0")

    val total = g("total_users").toDouble
    def pct(n: String): String = if (total <= 0) "0" else
      f"${100.0 * n.toDouble / total}%.2f".toDouble.toString

    val levelDist = Seq(
      "normal" -> g("normal_cnt"), "low" -> g("low_cnt"),
      "medium" -> g("medium_cnt"), "high" -> g("high_cnt"),
      "insufficient" -> g("insufficient_cnt")
    ).map { case (lv, c) => Map("anomaly_level" -> lv, "cnt" -> c, "pct" -> pct(c)) }.toList

    val evidenceDist = Seq(
      "insufficient" -> g("ev_insufficient"), "low_confidence" -> g("ev_low_conf"),
      "preliminary" -> g("ev_prelim"), "reliable" -> g("ev_reliable")
    ).map { case (lv, c) => Map("evidence_level" -> lv, "cnt" -> c, "pct" -> pct(c)) }.toList

    val hist = q(
      """SELECT CASE
        |    WHEN user_risk_score = 0 THEN '0'
        |    WHEN user_risk_score < 0.1 THEN '0~0.1'
        |    WHEN user_risk_score < 0.2 THEN '0.1~0.2'
        |    WHEN user_risk_score < 0.3 THEN '0.2~0.3'
        |    WHEN user_risk_score < 0.4 THEN '0.3~0.4'
        |    WHEN user_risk_score < 0.5 THEN '0.4~0.5'
        |    WHEN user_risk_score < 0.6 THEN '0.5~0.6'
        |    WHEN user_risk_score < 0.7 THEN '0.6~0.7'
        |    WHEN user_risk_score < 0.8 THEN '0.7~0.8'
        |    WHEN user_risk_score < 0.9 THEN '0.8~0.9'
        |    ELSE '0.9~1.0' END AS bucket,
        |  COUNT(*) cnt
        |FROM user_anomaly_results WHERE evidence_level <> 'insufficient'
        |GROUP BY 1 ORDER BY MIN(user_risk_score)""".stripMargin)

    val ruleRow = q(
      """SELECT
        |  SUM(CASE WHEN anomaly_reason LIKE '%burst_reviews%' THEN 1 ELSE 0 END) burst_reviews,
        |  SUM(CASE WHEN anomaly_reason LIKE '%high_24h_burst%' THEN 1 ELSE 0 END) high_24h_burst,
        |  SUM(CASE WHEN anomaly_reason LIKE '%extreme_rating_pattern%' THEN 1 ELSE 0 END) extreme_rating_pattern,
        |  SUM(CASE WHEN anomaly_reason LIKE '%high_frequency%' THEN 1 ELSE 0 END) high_frequency,
        |  SUM(CASE WHEN anomaly_reason LIKE '%wide_coverage%' THEN 1 ELSE 0 END) wide_coverage,
        |  SUM(CASE WHEN anomaly_reason LIKE '%composite_high%' THEN 1 ELSE 0 END) composite_high
        |FROM user_anomaly_results WHERE evidence_level <> 'insufficient'""".stripMargin)
      .headOption.getOrElse(Map.empty[String, String])
    val ruleHits = Seq("burst_reviews", "high_24h_burst", "extreme_rating_pattern",
      "high_frequency", "wide_coverage", "composite_high")
      .map(k => Map("rule" -> k, "cnt" -> ruleRow.getOrElse(k, "0"))).toList

    val features = List(Map(
      "avg_frequency" -> g("avg_frequency"), "avg_burst" -> g("avg_burst"),
      "avg_rating_pattern" -> g("avg_rating_pattern"), "avg_activity" -> g("avg_activity"),
      "avg_reviews" -> g("avg_reviews"), "avg_products" -> g("avg_products")))

    val result = ApiResponse.ok(ApiResponse.obj(
      ("total_users", ApiResponse.str(g("total_users"))),
      ("anomaly_candidates", ApiResponse.str(g("anomaly_candidates"))),
      ("high_risk_users", ApiResponse.str(g("high_cnt"))),
      ("insufficient_users", ApiResponse.str(g("ev_insufficient"))),
      ("level_dist", ApiResponse.arr(levelDist)),
      ("evidence_dist", ApiResponse.arr(evidenceDist)),
      ("score_hist", ApiResponse.arr(hist)),
      ("feature_stats", ApiResponse.arr(features)),
      ("rule_hits", ApiResponse.arr(ruleHits)),
      ("formula", "\"UserRisk = confidence × (0.25×Frequency + 0.35×Burst + 0.30×RatingPattern + 0.10×Activity)\""),
      ("thresholds", "{\"low\":0.40,\"medium\":0.55,\"high\":0.70}")
    ))
    usersOverviewCache = (now, result)
    result
  }

  @GetMapping(Array("/users/level-dist"))
  def usersLevel(): String = ok(q(
    """SELECT anomaly_level, COUNT(*) cnt,
      |  ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 2) pct
      |FROM user_anomaly_results GROUP BY anomaly_level""".stripMargin))

  @GetMapping(Array("/users/anomaly"))
  def usersAnomaly(
      @RequestParam(value = "level", required = false) level: String,
      @RequestParam(value = "limit", required = false) limit: String,
      @RequestParam(value = "minReviews", required = false) minReviews: String): String = {
    val lim = math.min(math.max(Option(limit).filter(_.nonEmpty).map(_.toInt).getOrElse(20), 1), 100)
    val cond = scala.collection.mutable.ArrayBuffer[String]()
    if (level != null && level.nonEmpty && level != "all")
      cond += s"anomaly_level = '${level.replaceAll("[^a-z_]", "")}'"
    else cond += "evidence_level <> 'insufficient'"
    Option(minReviews).filter(_.nonEmpty).foreach { v =>
      cond += s"review_count >= ${math.max(1, math.min(v.toInt, 100))}"
    }
    ok(q(
      s"""SELECT user_id, review_count, avg_rating, rating_variance, product_count,
         |  review_frequency, short_interval_count, short_interval_ratio,
         |  max_reviews_in_24h, max_24h_ratio, median_interval_hours, max_gap_hours,
         |  span_days, first_review_date, last_review_date,
         |  frequency_score, burst_score, rating_pattern_score, activity_score,
         |  evidence_level, confidence_weight, raw_risk_score,
         |  contrib_frequency, contrib_burst, contrib_rating_pattern, contrib_activity,
         |  user_risk_score, anomaly_reason, rule_detail, anomaly_level
         |FROM user_anomaly_results
         |WHERE ${cond.mkString(" AND ")}
         |ORDER BY CAST(user_risk_score AS DOUBLE) DESC,
         |         CAST(review_count AS INT) DESC, user_id
         |LIMIT $lim""".stripMargin))
  }

  /** 单用户行为证据：四维得分贡献 + 评论时间线（含相邻间隔） */
  @GetMapping(Array("/users/{userId}/detail"))
  def userDetail(@PathVariable userId: String): String = {
    val uid = userId.replaceAll("[^A-Za-z0-9_-]", "")
    if (uid.isEmpty) return ApiResponse.err(400, "invalid user_id")
    val profile = q(s"SELECT * FROM user_anomaly_results WHERE user_id='$uid' LIMIT 1")
      .headOption.map(ApiResponse.row).getOrElse("{}")
    val timeline = q(
      s"""SELECT review_date, timestamp, parent_asin, rating, title,
         |  substr(text, 1, 240) AS text_preview,
         |  ROUND((timestamp - LAG(timestamp) OVER (ORDER BY timestamp)) / 3600000.0, 2) AS gap_hours
         |FROM reviews WHERE user_id='$uid'
         |ORDER BY timestamp LIMIT 100""".stripMargin)
    ApiResponse.ok(ApiResponse.obj(
      ("profile", profile),
      ("timeline", "[" + timeline.map(rowJson).mkString(",") + "]")
    ))
  }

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
    // 实验四 × 实验五的交叉结果由 GraphRiskSummaryJob 离线预聚合。
    // 页面只读取小结果表，避免在 HTTP 请求中临时 JOIN 47 万用户。
    val riskByDeg = q(
      """SELECT deg_bucket, user_cnt, avg_risk, anom_cnt
        |FROM graph_risk_by_degree Order By deg_bucket""".stripMargin)
    val highRiskDeg = q(
      """SELECT utype, cnt, avg_degree
        |FROM graph_risk_by_type ORDER BY utype""".stripMargin)
    val mixedDetail = q(
      """SELECT community_id, node_type, node_name, display_name
        |FROM graph_mixed_products ORDER BY community_id""".stripMargin)
    val commRisk = q(
      """SELECT community_id, user_cnt, anom_cnt
        |FROM graph_community_risk ORDER BY anom_cnt DESC, user_cnt DESC""".stripMargin)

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
  def riskList(@RequestParam(name = "level", required = false) level: String,
               @RequestParam(name = "q", required = false) keyword: String,
               @RequestParam(name = "sort", required = false) sort: String): String = {
    val conds = scala.collection.mutable.ArrayBuffer.empty[String]
    Option(level).map(_.trim).filter(_.nonEmpty).foreach { l =>
      conds += s"risk_level='${l.replace("'", "")}'"
    }
    Option(keyword).map(_.trim).filter(_.nonEmpty).foreach { kw =>
      val k = kw.replace("'", "").replace("%", "").toLowerCase.take(50)
      conds += s"(LOWER(parent_asin) LIKE '%$k%' OR LOWER(product_title) LIKE '%$k%')"
    }
    val where = if (conds.isEmpty) "" else " WHERE " + conds.mkString(" AND ")
    val order = Option(sort).getOrElse("").trim match {
      case "reviews" => "CAST(review_count AS INT) DESC"
      case "low_rating" => "CAST(low_rating_ratio AS DOUBLE) DESC"
      case "anomaly" => "CAST(anomaly_ratio AS DOUBLE) DESC"
      case _ => "CAST(product_risk_score AS DOUBLE) DESC"
    }
    ok(q(
      s"""SELECT parent_asin, product_title, review_count, avg_rating, low_rating_ratio,
         |  anomaly_ratio, duplicate_ratio, user_risk_ratio, burst_score,
         |  ROUND(product_risk_score,4) product_risk_score, risk_level, risk_reason
         |FROM product_risk_results$where
         |ORDER BY $order LIMIT 50""".stripMargin))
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
  /** 告警对象可读名称：Amazon ASIN → 商品标题；Wikimedia 域名 → 中文来源名 */
  private val wikiLanguages: Map[String, String] = Map(
    "en" -> "英语", "az" -> "阿塞拜疆语", "tr" -> "土耳其语", "de" -> "德语", "fr" -> "法语",
    "ru" -> "俄语", "es" -> "西班牙语", "ja" -> "日语", "zh" -> "中文", "it" -> "意大利语",
    "pt" -> "葡萄牙语", "ar" -> "阿拉伯语", "fa" -> "波斯语", "pl" -> "波兰语", "nl" -> "荷兰语",
    "uk" -> "乌克兰语", "vi" -> "越南语", "id" -> "印度尼西亚语", "ko" -> "韩语", "sv" -> "瑞典语",
    "he" -> "希伯来语", "cs" -> "捷克语", "hu" -> "匈牙利语", "fi" -> "芬兰语", "ro" -> "罗马尼亚语",
    "da" -> "丹麦语", "bg" -> "保加利亚语", "el" -> "希腊语", "sr" -> "塞尔维亚语", "th" -> "泰语",
    "hi" -> "印地语", "bn" -> "孟加拉语", "ca" -> "加泰罗尼亚语", "hr" -> "克罗地亚语",
    "sk" -> "斯洛伐克语", "sl" -> "斯洛文尼亚语", "et" -> "爱沙尼亚语", "eu" -> "巴斯克语",
    "gl" -> "加利西亚语", "simple" -> "简单英语"
  )
  private val wikiProjects: Map[String, String] = Map(
    "wikipedia" -> "维基百科", "wiktionary" -> "维基词典", "wikinews" -> "维基新闻",
    "wikibooks" -> "维基教科书", "wikiquote" -> "维基语录", "wikisource" -> "维基文库",
    "wikiversity" -> "维基学院", "wikivoyage" -> "维基导游", "wikimedia" -> "维基媒体",
    "wikispecies" -> "维基物种"
  )

  /** 实时流告警对象（Wikimedia 域名）转换为自然名称，例如 en.wikipedia.org → 英语维基百科 */
  private def wikiSiteName(domain0: String): String = {
    val d = Option(domain0).getOrElse("").trim.toLowerCase.stripSuffix(".")
    if (d.endsWith("wikidata.org")) "维基数据实时编辑流"
    else if (d == "commons.wikimedia.org") "维基共享资源"
    else if (d == "meta.wikimedia.org" || d == "meta.wikimedia.org") "维基媒体元维基"
    else {
      val parts = d.split("\\.")
      val proj = if (parts.length >= 2) parts(parts.length - 2) else ""
      val lang = if (parts.length >= 3) parts(parts.length - 3) else ""
      wikiProjects.get(proj) match {
        case Some(pn) if lang.nonEmpty =>
          val ln = wikiLanguages.get(lang)
          val label = ln.map(_ + pn).getOrElse(s"$pn（${lang}）")
          if (lang == "www" || lang == "commons") pn else label
        case Some(pn) => pn
        case None =>
          if (d == "wikimedia.org") "维基媒体实时编辑流" else s"维基媒体实时流（$d）"
      }
    }
  }

  private def alertSourceName(asin: String): String = {
    if (asin == null || asin.isEmpty) ""
    else if (asin.startsWith("WM_")) wikiSiteName(asin.stripPrefix("WM_"))
    else if (asin.startsWith("HN_")) "Hacker News 实时评论流"
    else {
      val t = hive.titleOf(asin)
      if (t != null && t.nonEmpty && t != asin) t else asin
    }
  }

  @GetMapping(Array("/alerts"))
  def alerts(): String = {
    // 路径解析优先级：显式配置 → AMAZON_OUTPUT_DIR → 本机默认落盘目录（回放产物在 model_output）
    val explicit = sys.props.get("flink.alerts.path")
      .orElse(sys.env.get("FLINK_ALERTS_PATH"))
      .orElse(sys.env.get("AMAZON_OUTPUT_DIR").map(d => s"$d/flink_alerts.jsonl"))
    val path = explicit.filter(p => new java.io.File(p).exists).getOrElse {
      val defaults = Seq(
        "D:\\AmazonReviews\\data\\model_output\\flink_alerts.jsonl",
        "D:\\AmazonReviews\\data\\analysis\\output\\flink_alerts.jsonl")
      defaults.find(p => new java.io.File(p).exists)
        .getOrElse(explicit.getOrElse(defaults.head))
    }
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
          "product_title" -> alertSourceName(n.path("parent_asin").asText("")),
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

  /** Flink 实时作业运行指标（flink_alert_stats.json） */
  @GetMapping(Array("/flink/stats"))
  def flinkStats(): String = {
    val p = sys.props.get("flink.alert.stats.path")
      .orElse(sys.env.get("FLINK_ALERT_STATS_PATH"))
      .orElse(sys.env.get("AMAZON_OUTPUT_DIR").map(d => s"$d/flink_alert_stats.json"))
      .filter(x => new java.io.File(x).exists)
      .getOrElse {
        val defaults = Seq(
          "D:\\AmazonReviews\\data\\model_output\\flink_alert_stats.json",
          "D:\\AmazonReviews\\data\\analysis\\output\\flink_alert_stats.json")
        defaults.find(x => new java.io.File(x).exists).getOrElse(defaults.head)
      }
    val json = try {
      val src = scala.io.Source.fromFile(p, "UTF-8")
      try src.mkString.trim finally src.close()
    } catch { case _: Exception => "{}" }
    ApiResponse.ok(if (json.startsWith("{")) json else "{}")
  }

  /** 全量告警累计统计（类型/等级/时间趋势/Top 对象），避免只看最近 30 条导致图表剧烈波动 */
  @GetMapping(Array("/alerts/stats"))
  def alertsStats(): String = {
    val explicit = sys.props.get("flink.alerts.path")
      .orElse(sys.env.get("FLINK_ALERTS_PATH"))
      .orElse(sys.env.get("AMAZON_OUTPUT_DIR").map(d => s"$d/flink_alerts.jsonl"))
      .filter(x => new java.io.File(x).exists)
    val path = explicit.getOrElse {
      val defaults = Seq(
        "D:\\AmazonReviews\\data\\model_output\\flink_alerts.jsonl",
        "D:\\AmazonReviews\\data\\analysis\\output\\flink_alerts.jsonl")
      defaults.find(x => new java.io.File(x).exists).getOrElse(defaults.head)
    }
    val mapper = new com.fasterxml.jackson.databind.ObjectMapper()
    val root = mapper.createObjectNode()
    val typeCnt = scala.collection.mutable.Map.empty[String, Int].withDefaultValue(0)
    val levelCnt = scala.collection.mutable.Map.empty[String, Int].withDefaultValue(0)
    val asinCnt = scala.collection.mutable.Map.empty[String, Int].withDefaultValue(0)
    val minuteCnt = scala.collection.mutable.Map.empty[String, Int].withDefaultValue(0)
    val now = System.currentTimeMillis()
    var total = 0
    var recent60 = 0
    val lines = try {
      val src = scala.io.Source.fromFile(path, "UTF-8")
      try src.getLines().toList finally src.close()
    } catch { case _: Exception => Nil }
    lines.foreach { line =>
      try {
        val n = mapper.readTree(line)
        val t = n.path("alert_type").asText("unknown")
        val lv = n.path("alert_level").asText("unknown")
        val asin = n.path("parent_asin").asText("unknown")
        val det = n.path("detected_at").asLong(0L)
        val ts = if (det > 0) det else n.path("window_end").asLong(0L)
        total += 1
        typeCnt(t) = typeCnt(t) + 1
        levelCnt(lv) = levelCnt(lv) + 1
        asinCnt(asin) = asinCnt(asin) + 1
        if (ts > 0 && now - ts <= 60000L) recent60 += 1
        if (ts > 0 && now - ts <= 20L * 60L * 1000L) {
          val minute = new java.text.SimpleDateFormat("HH:mm").format(new java.util.Date(ts))
          minuteCnt(minute) = minuteCnt(minute) + 1
        }
      } catch { case _: Exception => }
    }
    val typeArr = mapper.createArrayNode()
    Seq("burst", "low_rating_ratio", "user_burst", "anomaly_cluster").foreach { t =>
      val o = mapper.createObjectNode(); o.put("type", t); o.put("cnt", typeCnt(t)); typeArr.add(o)
    }
    val levelArr = mapper.createArrayNode()
    Seq("low", "medium", "high").foreach { lv =>
      val o = mapper.createObjectNode(); o.put("level", lv); o.put("cnt", levelCnt(lv)); levelArr.add(o)
    }
    val asinArr = mapper.createArrayNode()
    asinCnt.toSeq.sortBy(-_._2).take(8).foreach { case (asin, cnt) =>
      val o = mapper.createObjectNode()
      o.put("parent_asin", asin)
      o.put("title", alertSourceName(asin))
      o.put("cnt", cnt)
      asinArr.add(o)
    }
    val timelineArr = mapper.createArrayNode()
    minuteCnt.toSeq.sortBy(_._1).foreach { case (minute, cnt) =>
      val o = mapper.createObjectNode(); o.put("minute", minute); o.put("cnt", cnt); timelineArr.add(o)
    }
    root.put("total", total)
    root.put("recent_60s", recent60)
    root.put("type_dist", typeArr)
    root.put("level_dist", levelArr)
    root.put("top_asins", asinArr)
    root.put("timeline", timelineArr)
    ApiResponse.ok(mapper.writeValueAsString(root))
  }

  // ---------- 实验七 趋势 ----------
  @GetMapping(Array("/trend/metrics"))
  def trendMetrics(): String = {
    val m = q(
      """SELECT mae_persistence, rmse_persistence, mape_persistence,
        |  wape_persistence, smape_persistence,
        |  mae_moving_average, rmse_moving_average, mape_moving_average,
        |  wape_moving_average, smape_moving_average,
        |  mae_linear, rmse_linear, mape_linear, wape_linear, smape_linear,
        |  mae_rf, rmse_rf, mape_rf, wape_rf, smape_rf
        |FROM product_trend_predictions
        |WHERE prediction_type = 'future_forecast'
        |  AND wape_linear IS NOT NULL LIMIT 1""".stripMargin)
    ApiResponse.ok(m.headOption.map(rowJson).getOrElse("{}"))
  }

  @volatile private var trendClsCache: (String, Map[String, String]) = null

  /** 趋势模型的常用分类指标：以“月评论量 >= 5 条”为高活跃月份，由预测值 >= 5 判别后计算 Accuracy/Precision/Recall/F1 */
  @GetMapping(Array("/trend/classification"))
  def trendClassification(): String = {
    val bid = q("SELECT batch_id FROM product_trend_predictions WHERE prediction_type='historical_test' LIMIT 1")
      .headOption.flatMap(_.get("batch_id")).getOrElse("")
    val cached = trendClsCache
    if (cached != null && cached._1 == bid && bid.nonEmpty) {
      ApiResponse.ok(rowJson(cached._2))
    } else {
      val rows = q(
        """SELECT COUNT(*) AS total,
          |  SUM(CASE WHEN actual_review_count >= 5 THEN 1 ELSE 0 END) AS positives,
          |  SUM(CASE WHEN actual_review_count >= 5 AND predicted_linear >= 5 THEN 1 ELSE 0 END) AS tp_lr,
          |  SUM(CASE WHEN actual_review_count < 5 AND predicted_linear >= 5 THEN 1 ELSE 0 END) AS fp_lr,
          |  SUM(CASE WHEN actual_review_count >= 5 AND predicted_linear < 5 THEN 1 ELSE 0 END) AS fn_lr,
          |  SUM(CASE WHEN actual_review_count < 5 AND predicted_linear < 5 THEN 1 ELSE 0 END) AS tn_lr,
          |  SUM(CASE WHEN actual_review_count >= 5 AND predicted_random_forest >= 5 THEN 1 ELSE 0 END) AS tp_rf,
          |  SUM(CASE WHEN actual_review_count < 5 AND predicted_random_forest >= 5 THEN 1 ELSE 0 END) AS fp_rf,
          |  SUM(CASE WHEN actual_review_count >= 5 AND predicted_random_forest < 5 THEN 1 ELSE 0 END) AS fn_rf,
          |  SUM(CASE WHEN actual_review_count < 5 AND predicted_random_forest < 5 THEN 1 ELSE 0 END) AS tn_rf
          |FROM product_trend_predictions WHERE prediction_type='historical_test'""".stripMargin)
      val r = rows.headOption.getOrElse(Map.empty[String, String])
      def d(k: String): Double = scala.util.Try(r.getOrElse(k, "0").toDouble).getOrElse(0.0)
      def fmt(v: Double): String = f"$v%.4f"
      def cls(prefix: String, tp: Double, fp: Double, fn: Double, tn: Double): Map[String, String] = {
        val total = tp + fp + fn + tn
        val precision = if (tp + fp > 0) tp / (tp + fp) else 0.0
        val recall = if (tp + fn > 0) tp / (tp + fn) else 0.0
        val f1 = if (precision + recall > 0) 2 * precision * recall / (precision + recall) else 0.0
        val acc = if (total > 0) (tp + tn) / total else 0.0
        Map(
          s"cls_${prefix}_accuracy" -> fmt(acc),
          s"cls_${prefix}_precision" -> fmt(precision),
          s"cls_${prefix}_recall" -> fmt(recall),
          s"cls_${prefix}_f1" -> fmt(f1)
        )
      }
      val out = Map(
        "cls_total" -> r.getOrElse("total", "0"),
        "cls_positives" -> r.getOrElse("positives", "0"),
        "cls_threshold" -> "5"
      ) ++ cls("lr", d("tp_lr"), d("fp_lr"), d("fn_lr"), d("tn_lr")) ++
        cls("rf", d("tp_rf"), d("fp_rf"), d("fn_rf"), d("tn_rf"))
      if (bid.nonEmpty && r.nonEmpty) trendClsCache = (bid, out)
      ApiResponse.ok(rowJson(out))
    }
  }

  @GetMapping(Array("/trend/series"))
  def trendSeries(@RequestParam("asin") asin: String): String = {
    val id = asin.replace("'", "")
    // 历史测试 + 未来预测都要返回；未来行 priority 靠后但不能被 LIMIT 截断
    ok(q(
      s"""SELECT t.target_month, t.actual_review_count,
         |  t.predicted_persistence, t.predicted_moving_average,
         |  t.predicted_linear, t.predicted_random_forest, t.prediction_type,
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

  // ---------- Spark MLlib 情感分类 ----------
  @GetMapping(Array("/sentiment/metrics"))
  def sentimentMetrics(): String = ok(q(
    """SELECT model, rows, accuracy, macro_f1,
      |  precision_negative, recall_negative,
      |  precision_positive, recall_positive,
      |  roc_auc, pr_auc, tn, fp, fn, tp
      |FROM sentiment_model_metrics
      |WHERE split='test'
      |ORDER BY macro_f1 DESC""".stripMargin))

  /** DistilBERT 情感微调实验指标（python-algorithms/bert-finetune 产出） */
  @GetMapping(Array("/sentiment/bert"))
  def sentimentBert(): String = {
    val path = sys.props.get("bert.metrics.path")
      .orElse(sys.env.get("AMAZON_BERT_METRICS"))
      .getOrElse("D:\\AmazonReviews\\models\\bert-sentiment-finetuned\\metrics.json")
    val f = new java.io.File(path)
    if (!f.exists) return ApiResponse.ok("{}")
    try {
      val src = scala.io.Source.fromFile(f, "UTF-8")
      try ApiResponse.ok(src.mkString) finally src.close()
    } catch {
      case _: Exception => ApiResponse.ok("{}")
    }
  }

  @GetMapping(Array("/sentiment/summary"))
  def sentimentSummary(): String = ok(q(
    """SELECT model_name, COUNT(*) evaluated_rows,
      |  SUM(CASE WHEN mismatch THEN 1 ELSE 0 END) mismatch_rows,
      |  ROUND(AVG(confidence), 4) average_confidence
      |FROM sentiment_predictions GROUP BY model_name""".stripMargin))

  @GetMapping(Array("/sentiment/mismatches"))
  def sentimentMismatches(): String = {
    val rows = q(
      """SELECT m.parent_asin, COALESCE(p.title, m.parent_asin) product_title,
        |  m.user_id,
        |  m.rating, m.actual_sentiment, m.predicted_sentiment,
        |  m.positive_probability, m.confidence,
        |  COALESCE(m.review_focus, 'single_product') review_focus,
        |  m.lexicon_total,
        |  m.review_date,
        |  m.title review_title, m.text_preview, m.model_name
        |FROM sentiment_mismatch_examples m
        |LEFT JOIN products p ON m.parent_asin=p.parent_asin
        |ORDER BY CAST(m.confidence AS DOUBLE) DESC LIMIT 30""".stripMargin)
    val predPath = sys.props.get("bert.mismatch.path")
      .orElse(sys.env.get("AMAZON_BERT_MISMATCH"))
      .getOrElse("D:\\AmazonReviews\\models\\bert-sentiment-finetuned\\mismatch_bert_predictions.json")
    val mapper = new com.fasterxml.jackson.databind.ObjectMapper()
    val bertByName = try {
      val n = mapper.readTree(new java.io.File(predPath))
      (0 until n.size()).map { i =>
        val o = n.get(i)
        val key = Seq(o.path("user_id").asText(""), o.path("parent_asin").asText(""),
          o.path("title").asText("")).mkString("|")
        key -> (o.path("bert_positive_probability").asText(""),
          o.path("bert_predicted_sentiment").asText(""))
      }.toMap
    } catch { case _: Exception => Map.empty[String, (String, String)] }
    val merged = rows.map { r =>
      val key = Seq(r.getOrElse("user_id", ""), r.getOrElse("parent_asin", ""),
        r.getOrElse("review_title", "")).mkString("|")
      bertByName.get(key) match {
        case Some((p, s)) => r + ("bert_positive_probability" -> p, "bert_predicted_sentiment" -> s)
        case None => r + ("bert_positive_probability" -> "", "bert_predicted_sentiment" -> "")
      }
    }
    ok(merged)
  }

  /** 单条评论全文（前端展开查看） */
  @GetMapping(Array("/sentiment/review-text"))
  def sentimentReviewText(@RequestParam("user_id") userId: String,
                          @RequestParam("parent_asin") asin: String,
                          @RequestParam("title") title: String): String = {
    val safeUser = userId.replace("'", "")
    val safeAsin = asin.replace("'", "")
    val safeTitle = title.replace("'", "")
    ok(q(
      s"""SELECT text FROM reviews
         |WHERE user_id='$safeUser' AND parent_asin='$safeAsin'
         |  AND title='$safeTitle' LIMIT 1""".stripMargin))
  }

  // ---------- Spark MLlib 商品 KMeans 分群 ----------
  @GetMapping(Array("/clusters/metrics"))
  def clusterMetrics(): String = {
    val rows = q(
    """SELECT selected_k, selected_seed, silhouette, training_cost,
      |  iterations, product_count, feature_count
      |FROM kmeans_model_metrics LIMIT 1""".stripMargin)
    ApiResponse.ok(rows.headOption.map(rowJson).getOrElse("{}"))
  }

  @GetMapping(Array("/clusters/k-evaluation"))
  def clusterKEvaluation(): String = ok(q(
    """SELECT k, silhouette, training_cost, iterations
      |FROM kmeans_k_evaluation ORDER BY CAST(k AS INT)""".stripMargin))

  @GetMapping(Array("/clusters/seed-stability"))
  def clusterSeedStability(): String = ok(q(
    """SELECT seed, selected_k, silhouette, training_cost, iterations
      |FROM kmeans_seed_stability ORDER BY CAST(seed AS INT)""".stripMargin))

  @GetMapping(Array("/clusters/profile"))
  def clusterProfile(): String = ok(q(
    """SELECT cluster_id, cluster_label, product_count,
      |  avg_review_count, avg_rating, avg_rating_variance,
      |  avg_low_rating_ratio, avg_high_rating_ratio,
      |  avg_verified_purchase_ratio, avg_helpful_positive_rate,
      |  avg_text_length, avg_daily_concentration
      |FROM kmeans_cluster_profile ORDER BY CAST(cluster_id AS INT)""".stripMargin))

  @GetMapping(Array("/clusters/products"))
  def clusterProducts(
      @RequestParam(name = "cluster", required = false) cluster: String
  ): String = {
    val cond = Option(cluster)
      .filter(_.nonEmpty)
      .map(c => s" WHERE cluster_id='${c.replace("'", "").take(8)}'")
      .getOrElse("")
    ok(q(
      s"""SELECT parent_asin, product_title, main_category, cluster_id, cluster_label,
         |  review_count, avg_rating, low_rating_ratio, rating_variance,
         |  verified_purchase_ratio, helpful_positive_rate,
         |  avg_text_length, daily_concentration
         |FROM product_clusters$cond
         |ORDER BY CAST(review_count AS INT) DESC LIMIT 100""".stripMargin))
  }

  // ---------- 模型可解释性 ----------
  @GetMapping(Array("/explain/trend"))
  def explainTrend(): String = ok(q(
    """SELECT model, feature, weight, abs_weight, direction, rank
      |FROM trend_feature_importance
      |ORDER BY model, CAST(rank AS INT)""".stripMargin))

  @GetMapping(Array("/explain/sentiment"))
  def explainSentiment(): String = ok(q(
    """SELECT term, coefficient, abs_coefficient, direction,
      |  direction_rank, model_name
      |FROM sentiment_feature_weights
      |ORDER BY direction, CAST(direction_rank AS INT)""".stripMargin))

  @GetMapping(Array("/explain/kmeans"))
  def explainKMeans(): String = ok(q(
    """SELECT cluster_id, cluster_label, feature,
      |  standardized_center, abs_center, direction
      |FROM kmeans_cluster_centers
      |ORDER BY CAST(cluster_id AS INT), CAST(abs_center AS DOUBLE) DESC""".stripMargin))
}
