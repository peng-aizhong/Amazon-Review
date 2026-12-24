package com.amazonreviews.controller

import java.time.LocalDateTime
import java.time.format.DateTimeFormatter

import com.amazonreviews.service.HiveService
import org.springframework.http.{HttpHeaders, MediaType, ResponseEntity}
import org.springframework.web.bind.annotation._

import scala.collection.mutable.ArrayBuffer

/**
 * 分析报告导出 API：
 *   GET /api/report/markdown —— 生成当前全部分析结果的 Markdown 报告并作为附件下载
 */
@RestController
@RequestMapping(Array("/api/report"))
class ReportController(hive: HiveService) {

  private def q(sql: String): List[Map[String, String]] =
    try hive.query(sql) catch { case _: Throwable => Nil }

  private def esc(s: String): String =
    Option(s).getOrElse("").replace("|", "/").replace("\r", " ").replace("\n", " ").trim

  private def table(headers: Seq[String], rows: Seq[Seq[String]]): String = {
    val sb = new StringBuilder
    sb.append("| ").append(headers.map(esc).mkString(" | ")).append(" |\n")
    sb.append("| ").append(headers.map(_ => "---").mkString(" | ")).append(" |\n")
    rows.foreach { r =>
      sb.append("| ").append(r.map(esc).mkString(" | ")).append(" |\n")
    }
    sb.append("\n")
    sb.toString
  }

  private def buildReport(): String = {
    val sb = new StringBuilder
    val now = LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm"))
    sb.append("# Amazon Reviews 电商评论可信度分析报告\n\n")
    sb.append(s"- 生成时间：$now\n")
    sb.append("- 数据来源：Amazon Reviews 2023 Electronics 数据集（50 万条评论、约 12.9 万商品）\n")
    sb.append("- 口径说明：异常分数与风险等级为无监督相对分层，不代表已证实虚假评论或故障概率。\n\n")

    // 一、总览
    def cnt(sql: String): String =
      try q(sql).headOption.flatMap(_.values.find(v => v != null)).getOrElse("-")
      catch { case _: Throwable => "-" }
    sb.append("## 一、数据总览\n\n")
    sb.append(s"- 评论总数：${cnt("SELECT COUNT(*) FROM reviews")}\n")
    sb.append(s"- 商品总数：${cnt("SELECT COUNT(*) FROM products")}\n")
    sb.append(s"- 用户总数：${cnt("SELECT COUNT(*) FROM user_statistics")}\n")
    sb.append(s"- 商品分类数：${cnt("SELECT COUNT(DISTINCT main_category) FROM products")}\n")
    sb.append(s"- 异常评论（中高等级）：${cnt("SELECT COUNT(*) FROM review_anomaly_results WHERE anomaly_level IN ('high','medium')")}\n")
    sb.append(s"- 近重复评论对：${cnt("SELECT COUNT(*) FROM duplicate_review_pairs")}\n")
    sb.append(s"- 高风险商品数：${cnt("SELECT COUNT(*) FROM product_risk_results WHERE risk_level='high'")}\n\n")

    val riskDist = q("SELECT risk_level, COUNT(*) cnt FROM product_risk_results GROUP BY risk_level ORDER BY risk_level")
    if (riskDist.nonEmpty) {
      val zh = Map("high" -> "高风险", "medium" -> "中风险", "low" -> "低风险")
      sb.append("### 商品风险等级分布\n\n")
      sb.append(table(Seq("风险等级", "商品数"),
        riskDist.map(r => Seq(zh.getOrElse(r.getOrElse("risk_level", ""), r.getOrElse("risk_level", "")), r.getOrElse("cnt", "")))))
    }

    // 二、评分分布
    val ratingDist = q("SELECT rating_bucket, review_count, ratio FROM review_rating_statistics WHERE scope='all' AND rating_bucket <> 'all' ORDER BY rating_bucket")
    if (ratingDist.nonEmpty) {
      sb.append("## 二、评分分布\n\n")
      val zh = Map("low" -> "低分（1-2 星）", "mid" -> "中分（3 星）", "high" -> "高分（4-5 星）")
      sb.append(table(Seq("评分区间", "评论数", "占比"),
        ratingDist.map(r => Seq(zh.getOrElse(r.getOrElse("rating_bucket", ""), r.getOrElse("rating_bucket", "")),
          r.getOrElse("review_count", ""), r.getOrElse("ratio", "")))))
    }

    // 三、异常评论
    val anomDist = q("SELECT anomaly_level, COUNT(*) cnt FROM review_anomaly_results GROUP BY anomaly_level ORDER BY anomaly_level")
    val anomReasons = q(
      """SELECT reason, COUNT(*) cnt FROM (
        |  SELECT explode(split(anomaly_reason, '[|]')) reason FROM review_anomaly_results
        |) t WHERE reason <> '' GROUP BY reason ORDER BY cnt DESC LIMIT 8""".stripMargin)
    sb.append("## 三、评论异常检测\n\n")
    if (anomDist.nonEmpty) {
      sb.append(table(Seq("异常等级", "评论数"), anomDist.map(r => Seq(r.getOrElse("anomaly_level", ""), r.getOrElse("cnt", "")))))
    }
    if (anomReasons.nonEmpty) {
      sb.append(table(Seq("命中规则", "评论数"), anomReasons.map(r => Seq(r.getOrElse("reason", ""), r.getOrElse("cnt", "")))))
    }

    // 四、高风险商品 Top 10
    val riskTop = q(
      """SELECT parent_asin, product_title, risk_level, product_risk_score, low_rating_ratio,
        |  anomaly_ratio, duplicate_ratio, review_count, risk_reason
        |FROM product_risk_results ORDER BY CAST(product_risk_score AS DOUBLE) DESC LIMIT 10""".stripMargin)
    if (riskTop.nonEmpty) {
      sb.append("## 四、高风险商品 Top 10\n\n")
      sb.append(table(Seq("ASIN", "商品名称", "风险等级", "风险分", "低评分率", "异常比例", "重复比例", "评论数", "风险原因"),
        riskTop.map(r => Seq(r.getOrElse("parent_asin", ""), r.getOrElse("product_title", ""), r.getOrElse("risk_level", ""),
          r.getOrElse("product_risk_score", ""), r.getOrElse("low_rating_ratio", ""), r.getOrElse("anomaly_ratio", ""),
          r.getOrElse("duplicate_ratio", ""), r.getOrElse("review_count", ""), r.getOrElse("risk_reason", "")))))
    }

    // 五、近重复评论
    val dupMethod = q("SELECT similarity_method, COUNT(*) cnt, AVG(similarity) avg_sim FROM duplicate_review_pairs GROUP BY similarity_method ORDER BY cnt DESC")
    if (dupMethod.nonEmpty) {
      sb.append("## 五、近重复评论\n\n")
      sb.append(table(Seq("检测方法", "评论对数量", "平均相似度"),
        dupMethod.map(r => Seq(r.getOrElse("similarity_method", ""), r.getOrElse("cnt", ""), r.getOrElse("avg_sim", "")))))
    }

    // 六、用户异常
    val userDist = q("SELECT anomaly_level, COUNT(*) cnt FROM user_anomaly_results GROUP BY anomaly_level ORDER BY anomaly_level")
    val userTop = q(
      """SELECT user_id, review_count, avg_rating, product_count, user_risk_score, anomaly_reason
        |FROM user_anomaly_results ORDER BY CAST(user_risk_score AS DOUBLE) DESC LIMIT 5""".stripMargin)
    sb.append("## 六、用户异常行为\n\n")
    if (userDist.nonEmpty) {
      sb.append(table(Seq("用户异常等级", "用户数"), userDist.map(r => Seq(r.getOrElse("anomaly_level", ""), r.getOrElse("cnt", "")))))
    }
    if (userTop.nonEmpty) {
      sb.append("风险分最高的 5 个用户：\n\n")
      sb.append(table(Seq("用户 ID", "评论数", "平均评分", "商品数", "用户风险分", "异常原因"),
        userTop.map(r => Seq(r.getOrElse("user_id", ""), r.getOrElse("review_count", ""), r.getOrElse("avg_rating", ""),
          r.getOrElse("product_count", ""), r.getOrElse("user_risk_score", ""), r.getOrElse("anomaly_reason", "")))))
    }

    // 七、商品聚类
    val km = q("SELECT selected_k, silhouette, product_count, iterations FROM kmeans_model_metrics LIMIT 1").headOption
    val kmProfile = q("SELECT cluster_id, cluster_label, product_count, avg_review_count, avg_rating, avg_low_rating_ratio FROM kmeans_cluster_profile ORDER BY CAST(cluster_id AS INT)")
    if (km.nonEmpty) {
      val m = km.get
      sb.append("## 七、商品 KMeans 分群\n\n")
      sb.append(s"- 选定簇数 K：${m.getOrElse("selected_k", "")}\n")
      sb.append(s"- 轮廓系数：${m.getOrElse("silhouette", "")}\n")
      sb.append(s"- 参与商品数：${m.getOrElse("product_count", "")}\n\n")
      if (kmProfile.nonEmpty) {
        sb.append(table(Seq("簇编号", "画像标签", "商品数", "平均评论数", "平均评分", "平均低评分率"),
          kmProfile.map(r => Seq(r.getOrElse("cluster_id", ""), r.getOrElse("cluster_label", ""), r.getOrElse("product_count", ""),
            r.getOrElse("avg_review_count", ""), r.getOrElse("avg_rating", ""), r.getOrElse("avg_low_rating_ratio", "")))))
      }
    }

    // 八、情感分类
    val sent = q("SELECT model, accuracy, macro_f1, roc_auc FROM sentiment_model_metrics WHERE split='test' ORDER BY CAST(macro_f1 AS DOUBLE) DESC")
    if (sent.nonEmpty) {
      sb.append("## 八、评论情感分类\n\n")
      sb.append(table(Seq("模型", "准确率", "Macro-F1", "ROC-AUC"),
        sent.map(r => Seq(r.getOrElse("model", ""), r.getOrElse("accuracy", ""), r.getOrElse("macro_f1", ""), r.getOrElse("roc_auc", "")))))
    }

    // 九、趋势预测
    val trend = q(
      """SELECT mae_linear, rmse_linear, wape_linear, mae_moving_average, wape_moving_average, wape_persistence, wape_rf
        |FROM product_trend_predictions WHERE prediction_type='future_forecast' AND wape_linear IS NOT NULL LIMIT 1""".stripMargin).headOption
    if (trend.nonEmpty) {
      val t = trend.get
      sb.append("## 九、商品评论趋势预测\n\n")
      sb.append(s"- 持续法：WAPE ${t.getOrElse("wape_persistence", "")}\n")
      sb.append(s"- 移动平均：WAPE ${t.getOrElse("wape_moving_average", "")}\n")
      sb.append(s"- 线性回归：MAE ${t.getOrElse("mae_linear", "")}，RMSE ${t.getOrElse("rmse_linear", "")}，WAPE ${t.getOrElse("wape_linear", "")}\n")
      sb.append(s"- 随机森林：WAPE ${t.getOrElse("wape_rf", "")}\n\n")
    }

    // 十、实时预警
    val alertPath = sys.props.get("flink.alerts.path")
      .orElse(sys.env.get("FLINK_ALERTS_PATH"))
      .getOrElse {
        val outputDir = sys.env.getOrElse("AMAZON_OUTPUT_DIR", "/analysis/output")
        s"$outputDir/flink_alerts.jsonl"
      }
    val alertLines =
      try {
        val src = scala.io.Source.fromFile(alertPath, "UTF-8")
        try src.getLines().toList finally src.close()
      } catch { case _: Throwable => Nil }
    sb.append("## 十、实时预警\n\n")
    if (alertLines.isEmpty) {
      sb.append("当前没有实时预警记录。\n")
    } else {
      val mapper = new com.fasterxml.jackson.databind.ObjectMapper()
      sb.append(s"累计预警记录 ${alertLines.size} 条，最近 5 条：\n\n")
      val items = alertLines.takeRight(5).reverse.flatMap { line =>
        try {
          val n = mapper.readTree(line)
          val asin = n.path("parent_asin").asText("")
          Some(Seq(asin, hive.titleOf(asin), n.path("alert_type").asText(""),
            n.path("alert_level").asText(""), n.path("alert_description").asText("")))
        } catch { case _: Throwable => None }
      }
      sb.append(table(Seq("ASIN", "商品名称", "预警类型", "等级", "说明"), items))
    }

    sb.append("\n---\n报告由系统根据已持久化的分析结果自动生成，数据更新后重新导出即可。\n")
    sb.toString()
  }

  @GetMapping(Array("/markdown"))
  def markdown(): ResponseEntity[String] = {
    val md = buildReport()
    ResponseEntity.ok()
      .header(HttpHeaders.CONTENT_TYPE, "text/markdown; charset=UTF-8")
      .header(HttpHeaders.CONTENT_DISPOSITION, "attachment; filename=\"amazon_reviews_analysis_report.md\"")
      .body(md)
  }

  private def csvField(value: String): String = {
    val v = Option(value).getOrElse("")
    if (v.contains(",") || v.contains("\"") || v.contains("\n") || v.contains("\r"))
      "\"" + v.replace("\"", "\"\"") + "\""
    else v
  }

  private def csvResponse(content: String, filename: String): ResponseEntity[String] = {
    // \uFEFF 是 UTF-8 BOM，避免 Excel 打开中文乱码
    ResponseEntity.ok()
      .header(HttpHeaders.CONTENT_TYPE, "text/csv; charset=UTF-8")
      .header(HttpHeaders.CONTENT_DISPOSITION, s"attachment; filename=\"$filename\"")
      .body("\uFEFF" + content)
  }

  private def buildCsv(headers: Seq[String], rows: Seq[Map[String, String]]): String = {
    val sb = new StringBuilder
    sb.append(headers.map(csvField).mkString(",")).append("\r\n")
    rows.foreach { r =>
      sb.append(headers.map(h => csvField(r.getOrElse(h, ""))).mkString(",")).append("\r\n")
    }
    sb.toString()
  }

  /** 导出商品风险列表 CSV（最多 1000 条，按风险分降序） */
  @GetMapping(Array("/risk.csv"))
  def riskCsv(@RequestParam(name = "level", required = false) level: String): ResponseEntity[String] = {
    val lv = Option(level).getOrElse("").trim.toLowerCase
    val safeLv = if (Set("high", "medium", "low").contains(lv)) lv else ""
    val cond = if (safeLv.nonEmpty) s" WHERE risk_level='$safeLv'" else ""
    val headers = Seq("parent_asin", "product_title", "risk_level", "product_risk_score",
      "review_count", "avg_rating", "low_rating_ratio", "anomaly_ratio", "duplicate_ratio",
      "user_risk_ratio", "burst_score", "risk_reason")
    val rows = q(
      s"""SELECT ${headers.mkString(", ")}
         |FROM product_risk_results$cond
         |ORDER BY CAST(product_risk_score AS DOUBLE) DESC LIMIT 1000""".stripMargin)
    val suffix = if (safeLv.nonEmpty) "_" + safeLv else ""
    csvResponse(buildCsv(headers, rows), s"risk_products$suffix.csv")
  }

  /** 导出异常评论列表 CSV（最多 1000 条，按异常分降序） */
  @GetMapping(Array("/anomaly.csv"))
  def anomalyCsv(@RequestParam(name = "level", required = false) level: String): ResponseEntity[String] = {
    val lv = Option(level).getOrElse("").trim.toLowerCase
    val safeLv = if (Set("high", "medium", "low", "normal").contains(lv)) lv else ""
    val cond = if (safeLv.nonEmpty) s" WHERE a.anomaly_level='$safeLv'" else ""
    val headers = Seq("review_id", "parent_asin", "product_title", "user_id", "rating", "review_date",
      "anomaly_score", "anomaly_level", "anomaly_reason")
    val rows = q(
      s"""SELECT a.review_id, a.parent_asin, COALESCE(p.title, a.parent_asin) AS product_title,
         |  a.user_id, a.rating, a.review_date, a.anomaly_score, a.anomaly_level, a.anomaly_reason
         |FROM review_anomaly_results a LEFT JOIN products p ON a.parent_asin = p.parent_asin
         |$cond ORDER BY CAST(a.anomaly_score AS DOUBLE) DESC LIMIT 1000""".stripMargin)
    val suffix = if (safeLv.nonEmpty) "_" + safeLv else ""
    csvResponse(buildCsv(headers, rows), s"anomaly_reviews$suffix.csv")
  }

  /** 导出近重复评论对 CSV（最多 1000 条，按相似度降序） */
  @GetMapping(Array("/duplicates.csv"))
  def duplicateCsv(): ResponseEntity[String] = {
    val headers = Seq("similarity_method", "similarity", "parent_asin_1", "parent_asin_2",
      "user_id_1", "user_id_2", "timestamp_1", "timestamp_2", "text_1", "text_2")
    val rows = q(
      s"""SELECT similarity_method, similarity, parent_asin_1, parent_asin_2,
         |  user_id_1, user_id_2, timestamp_1, timestamp_2, LEFT(text_1, 200) AS text_1, LEFT(text_2, 200) AS text_2
         |FROM duplicate_review_pairs ORDER BY CAST(similarity AS DOUBLE) DESC LIMIT 1000""".stripMargin)
    csvResponse(buildCsv(headers, rows), "duplicate_review_pairs.csv")
  }

  /** 导出用户异常评估 CSV（最多 1000 条，按 UserRisk 降序） */
  @GetMapping(Array("/users.csv"))
  def userCsv(@RequestParam(name = "level", required = false) level: String): ResponseEntity[String] = {
    val lv = Option(level).getOrElse("").trim.toLowerCase
    val safeLv = if (Set("high", "medium", "low", "normal").contains(lv)) lv else ""
    val cond = if (safeLv.nonEmpty) s" WHERE anomaly_level='$safeLv'" else ""
    val headers = Seq("user_id", "review_count", "avg_rating", "rating_variance", "product_count",
      "review_frequency", "short_interval_count", "user_risk_score", "anomaly_level", "anomaly_reason")
    val rows = q(
      s"""SELECT ${headers.mkString(", ")}
         |FROM user_anomaly_results$cond
         |ORDER BY CAST(user_risk_score AS DOUBLE) DESC LIMIT 1000""".stripMargin)
    val suffix = if (safeLv.nonEmpty) "_" + safeLv else ""
    csvResponse(buildCsv(headers, rows), s"user_anomaly$suffix.csv")
  }

  /** 导出商品聚类分群结果 CSV（最多 3000 条，可按 cluster 过滤） */
  @GetMapping(Array("/clusters.csv"))
  def clusterCsv(@RequestParam(name = "cluster", required = false) cluster: String): ResponseEntity[String] = {
    val cid = Option(cluster).getOrElse("").trim
    val safeCid = if (cid.matches("[0-9]{1,6}")) cid else ""
    val cond = if (safeCid.nonEmpty) s" WHERE cluster_id='$safeCid'" else ""
    val headers = Seq("parent_asin", "product_title", "main_category", "cluster_id", "cluster_label",
      "review_count", "avg_rating", "low_rating_ratio", "rating_variance",
      "verified_purchase_ratio", "helpful_positive_rate")
    val rows = q(
      s"""SELECT ${headers.mkString(", ")}
         |FROM product_clusters$cond
         |ORDER BY CAST(review_count AS INT) DESC LIMIT 3000""".stripMargin)
    val suffix = if (safeCid.nonEmpty) "_cluster_" + safeCid else ""
    csvResponse(buildCsv(headers, rows), s"product_clusters$suffix.csv")
  }

  /** 导出未来月度趋势预测 CSV */
  @GetMapping(Array("/trend.csv"))
  def trendCsv(): ResponseEntity[String] = {
    val headers = Seq("parent_asin", "target_month", "actual_review_count", "predicted_persistence",
      "predicted_moving_average", "predicted_linear", "predicted_random_forest", "prediction_type")
    val rows = q(
      s"""SELECT ${headers.mkString(", ")}
         |FROM product_trend_predictions
         |WHERE prediction_type='future_forecast'
         |ORDER BY parent_asin, target_month LIMIT 2000""".stripMargin)
    csvResponse(buildCsv(headers, rows), "product_trend_forecast.csv")
  }

  /** 导出实时预警 CSV */
  @GetMapping(Array("/alerts.csv"))
  def alertCsv(): ResponseEntity[String] = {
    val alertPath = sys.props.get("flink.alerts.path")
      .orElse(sys.env.get("FLINK_ALERTS_PATH"))
      .getOrElse {
        val outputDir = sys.env.getOrElse("AMAZON_OUTPUT_DIR", "/analysis/output")
        s"$outputDir/flink_alerts.jsonl"
      }
    val lines =
      try {
        val src = scala.io.Source.fromFile(alertPath, "UTF-8")
        try src.getLines().toList finally src.close()
      } catch { case _: Throwable => Nil }
    val mapper = new com.fasterxml.jackson.databind.ObjectMapper()
    val headers = Seq("parent_asin", "product_title", "alert_type", "alert_level", "review_count",
      "avg_rating", "low_rating_ratio", "window_start", "window_end", "alert_description")
    val rows = lines.takeRight(1000).map { line =>
      try {
        val n = mapper.readTree(line)
        val asin = n.path("parent_asin").asText("")
        Map(
          "parent_asin" -> asin,
          "product_title" -> hive.titleOf(asin),
          "alert_type" -> n.path("alert_type").asText(""),
          "alert_level" -> n.path("alert_level").asText(""),
          "review_count" -> n.path("review_count").asText(""),
          "avg_rating" -> n.path("avg_rating").asText(""),
          "low_rating_ratio" -> n.path("low_rating_ratio").asText(""),
          "window_start" -> n.path("window_start").asText(""),
          "window_end" -> n.path("window_end").asText(""),
          "alert_description" -> n.path("alert_description").asText("")
        )
      } catch { case _: Throwable => Map.empty[String, String] }
    }.filter(_.nonEmpty)
    csvResponse(buildCsv(headers, rows), "realtime_alerts.csv")
  }
}
