package com.amazonreviews.agent

import java.net.URI
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.nio.charset.StandardCharsets
import java.time.Duration
import java.util.concurrent.ConcurrentHashMap

import com.amazonreviews.config.LlmConfig
import com.amazonreviews.rag.RagService
import com.amazonreviews.service.HiveService
import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import com.fasterxml.jackson.databind.node.{ArrayNode, ObjectNode}
import org.springframework.stereotype.Service

import scala.collection.mutable.ArrayBuffer
import scala.jdk.CollectionConverters._

/**
 * 智能体（Agent）：把项目现有的分析结果、SQL 工作台和 RAG 知识库封装成工具，
 * 由大模型进行“规划 → 调用工具 → 汇总回答”。
 *
 *  - 配置 LLM_API_KEY（OpenAI 兼容接口，默认 DeepSeek）时走真正的 Function Calling 循环；
 *  - 未配置密钥或调用失败时，退化为本地规则路由（同样真实执行工具，零编造），保证可演示。
 */
@Service
class AgentService(hive: HiveService) {

  private val mapper = new ObjectMapper()
  private val chatHttp = HttpClient.newBuilder()
    .connectTimeout(Duration.ofSeconds(15))
    .build()

  private val apiKey = LlmConfig.apiKey
  private val apiBase = LlmConfig.apiBase
  private val model = LlmConfig.model
  private val apiUrl = LlmConfig.apiUrl
  private val timeoutSeconds = LlmConfig.timeoutSeconds

  def llmConfigured: Boolean = apiKey.nonEmpty

  // RAG 服务懒加载（首次使用才加载向量模型）
  private lazy val rag = new RagService(hive)

  // 会话记忆：sessionId -> 最近若干轮 (user, assistant)
  private val history = new ConcurrentHashMap[String, ArrayBuffer[(String, String)]]()

  // ---------------- 工具定义 ----------------
  case class ToolDef(name: String, description: String, parameters: String)

  private val tools: Seq[ToolDef] = Seq(
    ToolDef("get_overview", "获取数据集与分析结果总览：评论数、商品数、用户数、异常评论数、重复评论对数、风险商品分布、年度评论趋势。",
      """{"type":"object","properties":{}}"""),
    ToolDef("query_sql", "在只读 Spark SQL 引擎上执行一条查询语句（仅允许 SELECT/WITH/SHOW/DESCRIBE/EXPLAIN，最多返回 200 行）。可用表包括 reviews、products、review_anomaly_results、product_risk_results、product_trend_predictions、duplicate_review_pairs、user_anomaly_results、review_rating_statistics、graph_community_results 等。",
      """{"type":"object","properties":{"sql":{"type":"string","description":"要执行的只读 SQL 查询"}},"required":["sql"]}"""),
    ToolDef("search_products", "按商品名称关键字搜索商品，返回 ASIN 与标题。",
      """{"type":"object","properties":{"query":{"type":"string","description":"商品名称或品牌关键字"},"limit":{"type":"integer","description":"返回条数，1-20"}},"required":["query"]}"""),
    ToolDef("compare_products", "对比两个指定 ASIN 商品：返回两者的基础信息、风险等级与各风险维度、聚类标签，便于比较哪个更值得关注。",
      """{"type":"object","properties":{"asin1":{"type":"string","description":"第一个商品 ASIN"},"asin2":{"type":"string","description":"第二个商品 ASIN"}},"required":["asin1","asin2"]}"""),
    ToolDef("user_profile", "查询指定用户 ID 的画像与异常行为评估：评论数、平均评分、商品数、评论频率、UserRisk 风险分、异常等级和原因。",
      """{"type":"object","properties":{"user_id":{"type":"string","description":"用户 ID"}},"required":["user_id"]}"""),
    ToolDef("product_info", "查询指定 ASIN 商品的基础信息：标题、分类、平均评分、评分数量、价格、品牌。",
      """{"type":"object","properties":{"asin":{"type":"string","description":"商品 ASIN，如 B09XXJ5XNG"}},"required":["asin"]}"""),
    ToolDef("product_risk", "查询指定 ASIN 商品的风险评估结果：风险等级、综合风险分、低评分率、异常比例、重复比例、风险原因等。",
      """{"type":"object","properties":{"asin":{"type":"string","description":"商品 ASIN，如 B09XXJ5XNG"}},"required":["asin"]}"""),
    ToolDef("top_risk_products", "按综合风险分从高到低列出高风险商品。",
      """{"type":"object","properties":{"limit":{"type":"integer","description":"返回条数，1-20，默认 10"}}}"""),
    ToolDef("product_trend", "查询指定 ASIN 商品的月度评论趋势预测结果。",
      """{"type":"object","properties":{"asin":{"type":"string","description":"商品 ASIN"}},"required":["asin"]}"""),
    ToolDef("anomaly_summary", "获取评论异常检测结果汇总：异常等级分布与主要异常原因。",
      """{"type":"object","properties":{}}"""),
    ToolDef("duplicate_summary", "获取近重复评论检测结果汇总：重复评论对总数、各检测方法（sha1/simhash/minhash）数量与相似度分布、示例重复对。",
      """{"type":"object","properties":{}}"""),
    ToolDef("user_anomaly_summary", "获取用户异常行为检测结果：用户异常等级分布、风险最高的异常用户列表及原因。",
      """{"type":"object","properties":{"limit":{"type":"integer","description":"返回高风险用户条数，1-20，默认 10"}}}"""),
    ToolDef("sentiment_summary", "获取评论情感分类模型效果：逻辑回归/朴素贝叶斯等模型的准确率、Macro-F1、精确率、召回率、AUC，以及模型预测不一致情况汇总。",
      """{"type":"object","properties":{}}"""),
    ToolDef("cluster_summary", "获取商品 KMeans 聚类分群结果：选定的 K 值、轮廓系数、各簇规模与画像指标。",
      """{"type":"object","properties":{}}"""),
    ToolDef("graph_summary", "获取用户—商品二部图与 Louvain 社区发现结果：节点/边/社区数量、最大的社区、混合社区与高风险社区。",
      """{"type":"object","properties":{}}"""),
    ToolDef("trend_metrics", "获取商品评论趋势预测的模型评估指标（持续/移动平均/线性回归/随机森林的 MAE、RMSE、WAPE）和评论量最大的商品。",
      """{"type":"object","properties":{}}"""),
    ToolDef("top_products", "按评论数量列出最热门的商品排行。",
      """{"type":"object","properties":{"limit":{"type":"integer","description":"返回条数，1-20，默认 10"}}}"""),
    ToolDef("alerts_recent", "获取实时预警页面最近的 Flink 窗口预警记录（评论突增、低评分比例升高、异常评论集中、单用户刷屏）。",
      """{"type":"object","properties":{"limit":{"type":"integer","description":"返回条数，1-20，默认 10"}}}"""),
    ToolDef("rag_ask", "基于商品知识库、评论证据和分析结果做语义检索问答（混合检索 BM25+向量），适合回答“这个商品有什么问题”“用户对续航评价如何”等定性问题。可指定 ASIN 限定商品。",
      """{"type":"object","properties":{"question":{"type":"string","description":"要检索回答的问题"},"asin":{"type":"string","description":"可选，商品 ASIN"}},"required":["question"]}""")
  )

  def toolsJson: String = {
    val arr = mapper.createArrayNode()
    tools.foreach { t =>
      val o = arr.addObject()
      o.put("name", t.name)
      o.put("description", t.description)
      o.set[JsonNode]("parameters", mapper.readTree(t.parameters))
    }
    mapper.writeValueAsString(arr)
  }

  def statusJson: String = {
    val o = mapper.createObjectNode()
    o.put("llm_configured", llmConfigured)
    o.put("model", if (llmConfigured) model else "local-rule-router")
    o.put("endpoint", apiBase)
    o.put("tool_count", tools.size)
    mapper.writeValueAsString(o)
  }

  // ---------------- 工具实现 ----------------
  private def strNode(m: Map[String, String]): ObjectNode = {
    val o = mapper.createObjectNode()
    m.foreach { case (k, v) => if (v == null) o.putNull(k) else o.put(k, v) }
    o
  }

  private def sqlText(sql: String): String = {
    var s = Option(sql).getOrElse("").trim
    while (s.endsWith(";")) s = s.dropRight(1).trim
    s
  }

  private def validateSql(sql: String): String = {
    val clean = sqlText(sql)
    if (clean.isEmpty) throw new IllegalArgumentException("SQL 不能为空")
    val upper = clean.toUpperCase
    val head = upper.split("\\s+").headOption.getOrElse("")
    val allowed = Set("SELECT", "WITH", "SHOW", "DESCRIBE", "DESC", "EXPLAIN")
    if (!allowed.contains(head))
      throw new IllegalArgumentException(s"只允许 SELECT/WITH/SHOW/DESCRIBE/EXPLAIN，检测到: $head")
    if (head != "SHOW" && head != "DESCRIBE" && head != "DESC") {
      val forbidden = Seq("INSERT", "UPDATE", "DELETE", "DROP", "ALTER", "TRUNCATE",
        "MERGE", "GRANT", "REVOKE", "CREATE", "LOAD", "REPAIR", "MSCK", "SET", "USE")
      forbidden.foreach { kw =>
        if (("""(?s).*\b""" + kw + """\b.*""").r.matches(upper))
          throw new IllegalArgumentException(s"禁止执行: $kw（仅允许查询）")
      }
      if (upper.contains(";")) throw new IllegalArgumentException("不支持一次执行多条语句")
    }
    clean
  }

  private def safeAsin(value: String): String = {
    val asin = Option(value).getOrElse("").trim.toUpperCase
    if (!asin.matches("[A-Za-z0-9]{5,20}")) throw new IllegalArgumentException("asin 格式不合法")
    asin
  }

  private def executeTool(name: String, args: JsonNode): JsonNode = {
    val a = if (args == null || args.isNull) mapper.createObjectNode() else args
    name match {
      case "get_overview" =>
        def cnt(sql: String): String =
          try hive.query(sql).headOption.flatMap(_.values.headOption).getOrElse("0")
          catch { case _: Throwable => "0" }
        val risk = try hive.query("SELECT risk_level, COUNT(*) cnt FROM product_risk_results GROUP BY risk_level") catch { case _: Throwable => Nil }
        val anom = try hive.query("SELECT anomaly_level, COUNT(*) cnt FROM review_anomaly_results GROUP BY anomaly_level") catch { case _: Throwable => Nil }
        val cats = try hive.query("SELECT main_category, COUNT(*) cnt FROM products GROUP BY main_category ORDER BY CAST(cnt AS BIGINT) DESC LIMIT 10") catch { case _: Throwable => Nil }
        val o = mapper.createObjectNode()
        o.put("total_reviews", cnt("SELECT COUNT(*) cnt FROM reviews"))
        o.put("total_products", cnt("SELECT COUNT(*) cnt FROM products"))
        o.put("total_users", cnt("SELECT COUNT(*) cnt FROM user_statistics"))
        o.put("category_count", cnt("SELECT COUNT(DISTINCT main_category) AS c FROM products"))
        o.put("anomaly_total", cnt("SELECT COUNT(*) cnt FROM review_anomaly_results WHERE anomaly_level IN ('high','medium')"))
        o.put("duplicate_pairs", cnt("SELECT COUNT(*) cnt FROM duplicate_review_pairs"))
        o.put("risk_high", cnt("SELECT COUNT(*) cnt FROM product_risk_results WHERE risk_level='high'"))
        o.set[JsonNode]("risk_dist", mapper.valueToTree(risk.map(strNode).asJava))
        o.set[JsonNode]("anomaly_dist", mapper.valueToTree(anom.map(strNode).asJava))
        o.set[JsonNode]("category_dist", mapper.valueToTree(cats.map(strNode).asJava))
        o

      case "query_sql" =>
        val clean = validateSql(a.path("sql").asText(""))
        val upper = clean.toUpperCase
        val head = upper.split("\\s+").headOption.getOrElse("")
        val finalSql =
          if (head == "SHOW" || head == "DESCRIBE" || head == "DESC" || head == "EXPLAIN") clean
          else if ("""(?i)\bLIMIT\s+\d+""".r.findFirstIn(clean).isDefined) s"SELECT * FROM ($clean) __agent_t LIMIT 200"
          else s"$clean LIMIT 200"
        val rows = hive.query(finalSql).take(200)
        val o = mapper.createObjectNode()
        val cols = rows.headOption.map(_.keys.toSeq.sorted).getOrElse(Seq.empty)
        val colsArr = o.putArray("columns")
        cols.foreach(colsArr.add)
        val rowsArr = o.putArray("rows")
        rows.foreach(r => rowsArr.add(strNode(r)))
        o.put("row_count", rows.size)
        o.put("sql", clean)

      case "search_products" =>
        val q = a.path("query").asText("").trim
        if (q.isEmpty) throw new IllegalArgumentException("query 不能为空")
        val lim = Math.min(20, Math.max(1, a.path("limit").asInt(8)))
        val rows = hive.searchProducts(q, lim).map(strNode)
        mapper.valueToTree(rows.asJava)

      case "user_profile" =>
        val uid = a.path("user_id").asText("").trim
        if (!uid.matches("[A-Za-z0-9_-]{3,64}")) throw new IllegalArgumentException("user_id 格式不合法")
        val prof = hive.query(
          s"""SELECT user_id, review_count, avg_rating, rating_variance, low_rating_count, high_rating_count
             |FROM v_user_features WHERE user_id='$uid' LIMIT 1""".stripMargin).headOption.getOrElse(Map.empty[String, String])
        val anom = hive.query(
          s"""SELECT user_id, review_count, avg_rating, rating_variance, product_count,
             |  review_frequency, short_interval_count, user_risk_score, anomaly_reason, anomaly_level
             |FROM user_anomaly_results WHERE user_id='$uid' LIMIT 1""".stripMargin).headOption.getOrElse(Map.empty[String, String])
        val o = mapper.createObjectNode()
        o.put("user_id", uid)
        o.set[JsonNode]("profile", strNode(prof))
        o.set[JsonNode]("anomaly", strNode(anom))
        o

      case "compare_products" =>
        val a1 = safeAsin(a.path("asin1").asText(""))
        val a2 = safeAsin(a.path("asin2").asText(""))
        if (a1 == a2) throw new IllegalArgumentException("请提供两个不同的商品 ASIN")
        def one(asin: String): ObjectNode = {
          val p = hive.query(
            s"""SELECT parent_asin, title, main_category, average_rating, rating_number, price, store
               |FROM products WHERE parent_asin='$asin' LIMIT 1""".stripMargin).headOption.getOrElse(Map("parent_asin" -> asin))
          val pFixed = if (p.get("title").exists(v => v != null && v.nonEmpty)) p else p + ("title" -> hive.titleOf(asin))
          val r = hive.query(
            s"""SELECT parent_asin, risk_level, product_risk_score, low_rating_ratio, anomaly_ratio,
               |  duplicate_ratio, user_risk_ratio, burst_score, risk_reason, review_count, avg_rating
               |FROM product_risk_results WHERE parent_asin='$asin' LIMIT 1""".stripMargin).headOption.getOrElse(Map.empty[String, String])
          val c = hive.query(
            s"""SELECT cluster_id, cluster_label FROM product_clusters WHERE parent_asin='$asin' LIMIT 1""".stripMargin)
            .headOption.getOrElse(Map.empty[String, String])
          val o = mapper.createObjectNode()
          o.set[JsonNode]("product", strNode(pFixed))
          o.set[JsonNode]("risk", strNode(r))
          o.set[JsonNode]("cluster", strNode(c))
          o
        }
        val o = mapper.createObjectNode()
        o.put("asin1", a1)
        o.put("asin2", a2)
        o.set[JsonNode]("product1", one(a1))
        o.set[JsonNode]("product2", one(a2))
        o

      case "product_info" =>
        val asin = safeAsin(a.path("asin").asText(""))
        val rows = hive.query(
          s"""SELECT parent_asin, title, main_category, average_rating, rating_number,
             |  price, store, categories
             |FROM products WHERE parent_asin = '$asin' LIMIT 1""".stripMargin)
        val o = mapper.createObjectNode()
        o.put("asin", asin)
        o.set[JsonNode]("info", if (rows.nonEmpty) strNode(rows.head) else com.fasterxml.jackson.databind.node.NullNode.getInstance())
        o

      case "product_risk" =>
        val asin = safeAsin(a.path("asin").asText(""))
        val rows = hive.query(
          s"""SELECT parent_asin, product_title, risk_level, product_risk_score,
             |  low_rating_ratio, anomaly_ratio, duplicate_ratio, user_risk_ratio,
             |  burst_score, risk_reason, review_count, avg_rating
             |FROM product_risk_results WHERE parent_asin = '$asin' LIMIT 1""".stripMargin)
        val o = mapper.createObjectNode()
        o.put("asin", asin)
        o.put("product_title", hive.titleOf(asin))
        o.set[JsonNode]("risk", if (rows.nonEmpty) strNode(rows.head) else com.fasterxml.jackson.databind.node.NullNode.getInstance())
        o

      case "top_risk_products" =>
        val lim = Math.min(20, Math.max(1, a.path("limit").asInt(10)))
        val rows = hive.query(
          s"""SELECT parent_asin, product_title, risk_level, product_risk_score,
             |  low_rating_ratio, anomaly_ratio, duplicate_ratio, risk_reason, review_count, avg_rating
             |FROM product_risk_results ORDER BY CAST(product_risk_score AS DOUBLE) DESC LIMIT $lim""".stripMargin)
        mapper.valueToTree(rows.map(strNode).asJava)

      case "product_trend" =>
        val asin = safeAsin(a.path("asin").asText(""))
        val rows = hive.query(
          s"""SELECT target_month, actual_review_count, predicted_persistence,
             |  predicted_moving_average, predicted_linear, predicted_random_forest
             |FROM product_trend_predictions WHERE parent_asin = '$asin'
             |ORDER BY target_month LIMIT 12""".stripMargin)
        val o = mapper.createObjectNode()
        o.put("asin", asin)
        o.put("product_title", hive.titleOf(asin))
        o.set[JsonNode]("predictions", mapper.valueToTree(rows.map(strNode).asJava))
        if (rows.isEmpty) o.put("note", "该商品没有趋势预测结果（仅评论数足够多的商品会生成月度预测）")
        o

      case "anomaly_summary" =>
        val dist = try hive.query("SELECT anomaly_level, COUNT(*) cnt FROM review_anomaly_results GROUP BY anomaly_level") catch { case _: Throwable => Nil }
        val reasons = try hive.query(
          """SELECT reason, COUNT(*) cnt FROM (
            |  SELECT explode(split(anomaly_reason, '[|]')) reason FROM review_anomaly_results
            |) t WHERE reason <> '' GROUP BY reason ORDER BY cnt DESC LIMIT 6""".stripMargin) catch { case _: Throwable => Nil }
        val o = mapper.createObjectNode()
        o.set[JsonNode]("level_dist", mapper.valueToTree(dist.map(strNode).asJava))
        o.set[JsonNode]("top_reasons", mapper.valueToTree(reasons.map(strNode).asJava))
        o

      case "duplicate_summary" =>
        val total = try hive.query("SELECT COUNT(*) cnt FROM duplicate_review_pairs").headOption.flatMap(_.values.headOption).getOrElse("0") catch { case _: Throwable => "0" }
        val byMethod = try hive.query("SELECT similarity_method, COUNT(*) cnt, ROUND(AVG(similarity),4) avg_sim FROM duplicate_review_pairs GROUP BY similarity_method") catch { case _: Throwable => Nil }
        val samples = try hive.query(
          """SELECT similarity_method, parent_asin_1, parent_asin_2, user_id_1, user_id_2,
            |  ROUND(similarity,4) similarity, LEFT(text_1,120) text_1, LEFT(text_2,120) text_2
            |FROM duplicate_review_pairs ORDER BY CAST(similarity AS DOUBLE) DESC LIMIT 5""".stripMargin) catch { case _: Throwable => Nil }
        val o = mapper.createObjectNode()
        o.put("total_pairs", total)
        o.set[JsonNode]("by_method", mapper.valueToTree(byMethod.map(strNode).asJava))
        o.set[JsonNode]("samples", mapper.valueToTree(samples.map(strNode).asJava))
        o

      case "user_anomaly_summary" =>
        val lim = Math.min(20, Math.max(1, a.path("limit").asInt(10)))
        val dist = try hive.query("SELECT anomaly_level, COUNT(*) cnt FROM user_anomaly_results GROUP BY anomaly_level") catch { case _: Throwable => Nil }
        val top = try hive.query(
          s"""SELECT user_id, review_count, avg_rating, rating_variance, product_count,
             |  review_frequency, short_interval_count, user_risk_score, anomaly_reason, anomaly_level
             |FROM user_anomaly_results ORDER BY CAST(user_risk_score AS DOUBLE) DESC LIMIT $lim""".stripMargin) catch { case _: Throwable => Nil }
        val o = mapper.createObjectNode()
        o.set[JsonNode]("level_dist", mapper.valueToTree(dist.map(strNode).asJava))
        o.set[JsonNode]("top_users", mapper.valueToTree(top.map(strNode).asJava))
        o

      case "sentiment_summary" =>
        val metrics = try hive.query(
          """SELECT model, rows, accuracy, macro_f1,
            |  precision_negative, recall_negative, precision_positive, recall_positive,
            |  roc_auc, pr_auc, tn, fp, fn, tp
            |FROM sentiment_model_metrics WHERE split='test' ORDER BY CAST(macro_f1 AS DOUBLE) DESC""".stripMargin) catch { case _: Throwable => Nil }
        val summary = try hive.query(
          """SELECT model_name, COUNT(*) evaluated_rows,
            |  SUM(CASE WHEN mismatch THEN 1 ELSE 0 END) mismatch_rows,
            |  ROUND(AVG(confidence), 4) average_confidence
            |FROM sentiment_predictions GROUP BY model_name""".stripMargin) catch { case _: Throwable => Nil }
        val o = mapper.createObjectNode()
        o.set[JsonNode]("metrics", mapper.valueToTree(metrics.map(strNode).asJava))
        o.set[JsonNode]("predictions", mapper.valueToTree(summary.map(strNode).asJava))
        o

      case "cluster_summary" =>
        val metrics = try hive.query(
          """SELECT selected_k, selected_seed, silhouette, training_cost, iterations,
            |  product_count, feature_count FROM kmeans_model_metrics LIMIT 1""".stripMargin) catch { case _: Throwable => Nil }
        val profile = try hive.query(
          """SELECT cluster_id, cluster_label, product_count, avg_review_count, avg_rating,
            |  avg_rating_variance, avg_low_rating_ratio, avg_high_rating_ratio,
            |  avg_verified_purchase_ratio, avg_text_length, avg_daily_concentration
            |FROM kmeans_cluster_profile ORDER BY CAST(cluster_id AS INT)""".stripMargin) catch { case _: Throwable => Nil }
        val kEval = try hive.query(
          "SELECT k, silhouette, training_cost FROM kmeans_k_evaluation ORDER BY CAST(k AS INT)") catch { case _: Throwable => Nil }
        val o = mapper.createObjectNode()
        o.set[JsonNode]("metrics", if (metrics.nonEmpty) strNode(metrics.head) else mapper.createObjectNode())
        o.set[JsonNode]("profile", mapper.valueToTree(profile.map(strNode).asJava))
        o.set[JsonNode]("k_evaluation", mapper.valueToTree(kEval.map(strNode).asJava))
        o

      case "graph_summary" =>
        val nodes = try hive.query("SELECT node_type, COUNT(*) cnt FROM graph_node_results GROUP BY node_type") catch { case _: Throwable => Nil }
        val edges = try hive.query("SELECT COUNT(*) cnt FROM graph_edge_results").headOption.flatMap(_.values.headOption).getOrElse("0") catch { case _: Throwable => "0" }
        val comms = try hive.query("SELECT COUNT(*) cnt FROM graph_community_results").headOption.flatMap(_.values.headOption).getOrElse("0") catch { case _: Throwable => "0" }
        val topComm = try hive.query(
          """SELECT community_id, user_count, product_count, total_nodes, avg_product_rating, low_rating_ratio
            |FROM graph_community_results ORDER BY CAST(total_nodes AS INT) DESC LIMIT 8""".stripMargin) catch { case _: Throwable => Nil }
        val mixed = try hive.query(
          """SELECT community_id, user_count, product_count, total_nodes, avg_product_rating, low_rating_ratio
            |FROM graph_community_results WHERE CAST(user_count AS INT) > 0 AND CAST(product_count AS INT) > 0
            |ORDER BY CAST(total_nodes AS INT) DESC LIMIT 5""".stripMargin) catch { case _: Throwable => Nil }
        val commRisk = try hive.query(
          "SELECT community_id, user_cnt, anom_cnt FROM graph_community_risk ORDER BY CAST(anom_cnt AS INT) DESC, CAST(user_cnt AS INT) DESC LIMIT 5") catch { case _: Throwable => Nil }
        val o = mapper.createObjectNode()
        o.set[JsonNode]("nodes", mapper.valueToTree(nodes.map(strNode).asJava))
        o.put("edges", edges)
        o.put("communities", comms)
        o.set[JsonNode]("top_communities", mapper.valueToTree(topComm.map(strNode).asJava))
        o.set[JsonNode]("mixed_communities", mapper.valueToTree(mixed.map(strNode).asJava))
        o.set[JsonNode]("risky_communities", mapper.valueToTree(commRisk.map(strNode).asJava))
        o

      case "trend_metrics" =>
        val metrics = try hive.query(
          """SELECT mae_persistence, rmse_persistence, mape_persistence, wape_persistence,
            |  mae_moving_average, rmse_moving_average, wape_moving_average,
            |  mae_linear, rmse_linear, wape_linear,
            |  mae_rf, rmse_rf, wape_rf
            |FROM product_trend_predictions
            |WHERE prediction_type = 'future_forecast' AND wape_linear IS NOT NULL LIMIT 1""".stripMargin) catch { case _: Throwable => Nil }
        val top = try hive.query(
          """SELECT DISTINCT t.parent_asin, COALESCE(p.title, t.parent_asin) product_title,
            |  SUM(CAST(t.actual_review_count AS DOUBLE)) total_actual
            |FROM product_trend_predictions t LEFT JOIN products p ON t.parent_asin=p.parent_asin
            |GROUP BY t.parent_asin, p.title ORDER BY total_actual DESC LIMIT 10""".stripMargin) catch { case _: Throwable => Nil }
        val o = mapper.createObjectNode()
        o.set[JsonNode]("metrics", if (metrics.nonEmpty) strNode(metrics.head) else mapper.createObjectNode())
        o.set[JsonNode]("top_trend_products", mapper.valueToTree(top.map(strNode).asJava))
        o

      case "top_products" =>
        val lim = Math.min(20, Math.max(1, a.path("limit").asInt(10)))
        val rows = hive.query(
          s"""SELECT p.parent_asin, p.review_count, p.avg_rating, p.low_rating_ratio,
             |  COALESCE(pr.title, p.parent_asin) product_title
             |FROM product_statistics p LEFT JOIN products pr ON p.parent_asin = pr.parent_asin
             |ORDER BY CAST(p.review_count AS INT) DESC LIMIT $lim""".stripMargin)
        mapper.valueToTree(rows.map(strNode).asJava)

      case "alerts_recent" =>
        val lim = Math.min(20, Math.max(1, a.path("limit").asInt(10)))
        val path = sys.props.get("flink.alerts.path")
          .orElse(sys.env.get("FLINK_ALERTS_PATH"))
          .getOrElse {
            val outputDir = sys.env.getOrElse("AMAZON_OUTPUT_DIR", "/analysis/output")
            s"$outputDir/flink_alerts.jsonl"
          }
        val lines =
          try {
            val src = scala.io.Source.fromFile(path, "UTF-8")
            try src.getLines().toList finally src.close()
          } catch { case _: Throwable => Nil }
        val items = lines.takeRight(lim).reverse.flatMap { line =>
          try {
            val n = mapper.readTree(line)
            val o = mapper.createObjectNode()
            val asin = n.path("parent_asin").asText("")
            o.put("parent_asin", asin)
            o.put("product_title", hive.titleOf(asin))
            o.put("alert_type", n.path("alert_type").asText(""))
            o.put("alert_level", n.path("alert_level").asText(""))
            o.put("alert_description", n.path("alert_description").asText(""))
            o.put("review_count", n.path("review_count").asText(""))
            o.put("avg_rating", n.path("avg_rating").asText(""))
            o.put("low_rating_ratio", n.path("low_rating_ratio").asText(""))
            o.put("window_start", n.path("window_start").asText(""))
            o.put("window_end", n.path("window_end").asText(""))
            Some(o)
          } catch { case _: Throwable => None }
        }
        val arr = mapper.createArrayNode()
        items.foreach(arr.add)
        arr

      case "rag_ask" =>
        val q = a.path("question").asText("").trim
        if (q.isEmpty) throw new IllegalArgumentException("question 不能为空")
        val asin = Option(a.path("asin").asText("")).map(_.trim).getOrElse("")
        val r = rag.ask(q, 6, sessionId = "", contextAsin = asin)
        val o = mapper.createObjectNode()
        o.put("answer", r.path("answer").asText(""))
        o.put("mode", r.path("mode").asText(""))
        o.put("intent", r.path("intent").asText(""))
        o.put("context_asin", r.path("context_asin").asText(""))
        val ev = r.path("evidence")
        o.put("evidence_count", ev.size())
        val evArr = o.putArray("evidence")
        ev.elements().asScala.take(6).foreach { e =>
          val item = evArr.addObject()
          item.put("id", e.path("id").asText(""))
          item.put("doc_type", e.path("doc_type").asText(""))
          item.put("source", e.path("source").asText(""))
          item.put("rating", e.path("rating").asText(""))
          item.put("review_date", e.path("review_date").asText(""))
          item.put("title", e.path("title").asText(""))
          item.put("text", e.path("body").asText(e.path("text").asText("")).take(300))
        }
        o

      case other =>
        throw new IllegalArgumentException(s"未知工具: $other")
    }
  }

  // ---------------- 本地规则路由（无 LLM 密钥时的回退） ----------------
  private def asinIn(text: String): String = {
    val m = "(?i)\\bB0[A-Z0-9]{8}\\b".r.findFirstIn(text)
    m.map(_.toUpperCase).getOrElse("")
  }

  private def summarizeOverview(n: JsonNode): String = {
    val riskDist = n.path("risk_dist").elements().asScala.map { r =>
      val lv = r.path("risk_level").asText()
      val label = lv match { case "high" => "高风险"; case "medium" => "中风险"; case "low" => "低风险"; case x => x }
      s"$label ${r.path("cnt").asText()}"
    }.mkString("、")
    val anomDist = n.path("anomaly_dist").elements().asScala.map { r =>
      val lv = r.path("anomaly_level").asText()
      val label = lv match { case "high" => "高异常"; case "medium" => "中异常"; case "low" => "低异常"; case "normal" => "正常"; case x => x }
      s"$label ${r.path("cnt").asText()}"
    }.mkString("、")
    val catCount = n.path("category_count").asText("")
    val catText = if (catCount.nonEmpty && catCount != "0") s"，覆盖 $catCount 个商品分类" else ""
    s"当前数据集共有 ${n.path("total_reviews").asText()} 条评论、${n.path("total_products").asText()} 个商品$catText、${n.path("total_users").asText()} 个用户。" +
      s"异常评论（中高等级）${n.path("anomaly_total").asText()} 条（$anomDist），近重复评论对 ${n.path("duplicate_pairs").asText()} 对，" +
      s"高风险商品 ${n.path("risk_high").asText()} 个（风险分布：$riskDist）。"
  }

  private def summarizeTopRisk(arr: JsonNode): String = {
    if (!arr.isArray || arr.size() == 0) return "没有找到风险商品结果。"
    val lines = arr.elements().asScala.zipWithIndex.map { case (r, i) =>
      val title = r.path("product_title").asText("")
      val t = if (title.isEmpty) r.path("parent_asin").asText("") else title.take(40)
      s"${i + 1}. ${r.path("parent_asin").asText("")} $t：风险分 ${r.path("product_risk_score").asText("")}，低评分率 ${r.path("low_rating_ratio").asText("")}，异常比例 ${r.path("anomaly_ratio").asText("")}，评论数 ${r.path("review_count").asText("")}"
    }.mkString("\n")
    s"按综合风险分排序的高风险商品如下：\n$lines"
  }

  private def summarizeAnomaly(n: JsonNode): String = {
    val dist = n.path("level_dist").elements().asScala.map { r =>
      val lv = r.path("anomaly_level").asText()
      val label = lv match { case "high" => "高"; case "medium" => "中"; case "low" => "低"; case "normal" => "正常"; case x => x }
      s"$label ${r.path("cnt").asText()} 条"
    }.mkString("，")
    val reasons = n.path("top_reasons").elements().asScala.map { r =>
      s"${r.path("reason").asText("")} ${r.path("cnt").asText("")} 条"
    }.mkString("、")
    s"异常检测等级分布：$dist。主要标记原因：$reasons。"
  }

  private def parseLimit(q: String, default: Int): Int = {
    val m = "(?i)(?:前|top\\s*)(\\d+|[一二两三四五六七八九十]+)".r.findFirstMatchIn(q)
    m.map { mt =>
      val s = mt.group(1)
      val n =
        if (s.forall(_.isDigit)) s.toInt
        else s match {
          case "一" => 1; case "二" | "两" => 2; case "三" => 3; case "四" => 4
          case "五" => 5; case "六" => 6; case "七" => 7; case "八" => 8; case "九" => 9
          case "十" => 10; case "二十" => 20; case _ => default
        }
      Math.min(20, Math.max(1, n))
    }.getOrElse(default)
  }

  private def summarizeSentiment(n: JsonNode): String = {
    val metrics = n.path("metrics")
    val models = metrics.elements().asScala.map { m =>
      val name = m.path("model").asText("") match {
        case "logistic_regression" => "逻辑回归"
        case "naive_bayes" => "朴素贝叶斯"
        case x => x
      }
      s"$name：Macro-F1 ${m.path("macro_f1").asText("")}，准确率 ${m.path("accuracy").asText("")}，ROC-AUC ${m.path("roc_auc").asText("")}"
    }.mkString("；")
    val preds = n.path("predictions").elements().asScala.map { pr =>
      s"${pr.path("model_name").asText("")} 评估 ${pr.path("evaluated_rows").asText("")} 条，与星级不一致 ${pr.path("mismatch_rows").asText("")} 条"
    }.mkString("；")
    val base = if (models.nonEmpty) s"测试集情感分类效果：$models。" else "没有找到情感分类模型指标。"
    base + (if (preds.nonEmpty) s"预测汇总：$preds。" else "")
  }

  private def summarizeDuplicate(n: JsonNode): String = {
    val total = n.path("total_pairs").asText("0")
    val byMethod = n.path("by_method").elements().asScala.map { m =>
      s"${m.path("similarity_method").asText("")} ${m.path("cnt").asText("")} 对（平均相似度 ${m.path("avg_sim").asText("")}）"
    }.mkString("、")
    val samples = n.path("samples").elements().asScala.take(3).zipWithIndex.map { case (s, i) =>
      val t1 = s.path("text_1").asText("").replace("\n", " ").take(40)
      val t2 = s.path("text_2").asText("").replace("\n", " ").take(40)
      s"示例${i + 1}：${s.path("parent_asin_1").asText("")} 与 ${s.path("parent_asin_2").asText("")} 相似度 ${s.path("similarity").asText("")}，「$t1」/「$t2」"
    }.mkString("；")
    s"近重复评论对共 $total 对，按方法分布：$byMethod。" + (if (samples.nonEmpty) s"相似度最高的几条：$samples。" else "")
  }

  private def userLevelZh(lv: String): String = lv match {
    case "high" => "高异常"; case "medium" => "中异常"; case "low" => "低异常"; case "normal" => "正常"; case x => x
  }
  private def riskLevelZh(lv: String): String = lv match {
    case "high" => "高风险"; case "medium" => "中风险"; case "low" => "低风险"; case x => x
  }

  private def summarizeUsers(n: JsonNode): String = {
    val dist = n.path("level_dist").elements().asScala.map { r =>
      s"${userLevelZh(r.path("anomaly_level").asText())} ${r.path("cnt").asText()} 人"
    }.mkString("、")
    val top = n.path("top_users").elements().asScala.take(5).zipWithIndex.map { case (u, i) =>
      s"${i + 1}. 用户 ${u.path("user_id").asText("").take(10)}…：风险分 ${u.path("user_risk_score").asText("")}，评论 ${u.path("review_count").asText("")} 条，商品 ${u.path("product_count").asText("")} 个，评级 ${u.path("anomaly_level").asText("")}（${u.path("anomaly_reason").asText("")}）"
    }.mkString("\n")
    s"用户异常等级分布：$dist。风险分最高的用户：\n$top"
  }

  private def summarizeCluster(n: JsonNode): String = {
    val m = n.path("metrics")
    val base = if (m.isMissingNode || m.isNull || m.size() == 0) "没有找到 KMeans 聚类结果。"
      else s"商品 KMeans 聚类选定 K=${m.path("selected_k").asText("")}，轮廓系数 ${m.path("silhouette").asText("")}，参与商品 ${m.path("product_count").asText("")} 个，迭代 ${m.path("iterations").asText("")} 次。"
    val prof = n.path("profile").elements().asScala.map { c =>
      s"簇 ${c.path("cluster_id").asText("")}（${c.path("cluster_label").asText("")}）：${c.path("product_count").asText("")} 个商品，平均评论数 ${c.path("avg_review_count").asText("")}，平均评分 ${c.path("avg_rating").asText("")}，低评分率 ${c.path("avg_low_rating_ratio").asText("")}"
    }.mkString("\n")
    base + (if (prof.nonEmpty) s"\n各簇画像：\n$prof" else "")
  }

  private def summarizeGraph(n: JsonNode): String = {
    val nodes = n.path("nodes").elements().asScala.map { r =>
      val t = r.path("node_type").asText("") match { case "user" => "用户"; case "product" => "商品"; case x => x }
      s"$t ${r.path("cnt").asText("")} 个"
    }.mkString("、")
    val top = n.path("top_communities").elements().asScala.take(5).map { c =>
      s"社区 ${c.path("community_id").asText("")}（${c.path("total_nodes").asText("")} 个节点：用户 ${c.path("user_count").asText("")}、商品 ${c.path("product_count").asText("")}）"
    }.mkString("；")
    val risky = n.path("risky_communities").elements().asScala.take(3).map { c =>
      s"社区 ${c.path("community_id").asText("")}（异常用户 ${c.path("anom_cnt").asText("")} 个）"
    }.mkString("、")
    s"用户—商品二部图共有 ${n.path("edges").asText("0")} 条边、${n.path("communities").asText("0")} 个 Louvain 社区，节点分布：$nodes。最大的几个社区：$top。" +
      (if (risky.nonEmpty) s"异常用户较集中的社区：$risky。" else "")
  }

  private def summarizeTrend(n: JsonNode): String = {
    val m = n.path("metrics")
    val base =
      if (m.isMissingNode || m.isNull || m.size() == 0) "没有找到趋势预测评估指标。"
      else s"趋势预测模型评估：持续法 WAPE ${m.path("wape_persistence").asText("")}、移动平均 WAPE ${m.path("wape_moving_average").asText("")}、线性回归 WAPE ${m.path("wape_linear").asText("")}（MAE ${m.path("mae_linear").asText("")}）、随机森林 WAPE ${m.path("wape_rf").asText("")}。WAPE 越低越好。"
    val top = n.path("top_trend_products").elements().asScala.take(5).zipWithIndex.map { case (t, i) =>
      s"${i + 1}. ${t.path("product_title").asText("").take(36)}（${t.path("parent_asin").asText("")}）：历史月度评论合计 ${t.path("total_actual").asText("")}"
    }.mkString("\n")
    base + (if (top.nonEmpty) s"\n纳入趋势预测且评论量较大的商品：\n$top" else "")
  }

  private def summarizeTopProducts(arr: JsonNode): String = {
    if (!arr.isArray || arr.size() == 0) return "没有找到商品排行结果。"
    val lines = arr.elements().asScala.zipWithIndex.map { case (r, i) =>
      s"${i + 1}. ${r.path("product_title").asText("").take(40)}（${r.path("parent_asin").asText("")}）：评论数 ${r.path("review_count").asText("")}，平均评分 ${r.path("avg_rating").asText("")}，低评分率 ${r.path("low_rating_ratio").asText("")}"
    }.mkString("\n")
    s"按评论数量排序的热门商品：\n$lines"
  }

  private def summarizeAlerts(arr: JsonNode): String = {
    if (!arr.isArray || arr.size() == 0)
      return "当前没有实时预警记录。可以确认 Kafka 和 Flink 预警作业已启动后，在“实时预警”页点击回放生成。"
    val typeZh = Map("burst" -> "评论量突增", "low_rating_ratio" -> "低评分比例升高",
      "anomaly_cluster" -> "异常评论集中", "user_burst" -> "单用户刷屏")
    val lines = arr.elements().asScala.take(8).map { a =>
      val t = typeZh.getOrElse(a.path("alert_type").asText(""), a.path("alert_type").asText(""))
      val lv = a.path("alert_level").asText("") match { case "high" => "高"; case "medium" => "中"; case x => x }
      s"【$lv】$t：${a.path("product_title").asText("").take(28)}（${a.path("parent_asin").asText("")}），窗口评论 ${a.path("review_count").asText("")} 条，${a.path("alert_description").asText("")}"
    }.mkString("\n")
    s"最近 ${arr.size()} 条 Flink 窗口预警（按时间倒序前 8 条）：\n$lines"
  }

  private def localRouter(message: String, steps: ArrayBuffer[ObjectNode]): (String, JsonNode) = {
    val q = message.trim
    val upper = q.toUpperCase
    def run(tool: String, args: ObjectNode): JsonNode = {
      val res = executeTool(tool, args)
      val step = mapper.createObjectNode()
      step.put("tool", tool)
      step.set[JsonNode]("args", args)
      step.put("result_preview", mapper.writeValueAsString(res).take(600))
      steps += step
      res
    }
    def runWith(tool: String, k: String, v: String): JsonNode = {
      val a = mapper.createObjectNode(); a.put(k, v); run(tool, a)
    }
    def runLimit(tool: String, lim: Int): JsonNode = {
      val a = mapper.createObjectNode(); a.put("limit", lim); run(tool, a)
    }
    def okAns(ans: String, res: JsonNode): (String, JsonNode) = (ans, res)

    // 1. 直接写 SQL
    val head = upper.split("\\s+").headOption.getOrElse("")
    if (Set("SELECT", "WITH", "SHOW", "DESCRIBE", "DESC", "EXPLAIN").contains(head)) {
      val res = runWith("query_sql", "sql", q)
      val cols = res.path("columns").elements().asScala.map(_.asText()).mkString(" | ")
      val rows = res.path("rows").elements().asScala.take(10).map { r =>
        res.path("columns").elements().asScala.map(c => r.path(c.asText()).asText("")).mkString(" | ")
      }.mkString("\n")
      return okAns(s"已执行 SQL，返回 ${res.path("row_count").asText()} 行。\n列：$cols\n前几行：\n$rows", res)
    }

    // 1-A. 用户画像 / 用户风险问题（用户 ID 一般为 16~24 位大写字母数字）
    val uidMatches = "(?i)\\b[A-Z0-9]{16,40}\\b".r.findAllIn(q).map(_.toUpperCase).toSeq.distinct
      .filterNot(_.matches("B0[A-Z0-9]{8}"))
    if (uidMatches.nonEmpty && (q.contains("用户") || q.toLowerCase.contains("user") || q.contains("画像") || q.contains("刷单") || q.contains("风险分"))) {
      val res = runWith("user_profile", "user_id", uidMatches.head)
      val p = res.path("profile"); val an = res.path("anomaly")
      if (p.size() == 0 && an.size() == 0) {
        return okAns(s"没有找到用户 ${uidMatches.head} 的画像或异常评估记录，请确认用户 ID 是否完整。", res)
      }
      val lv = an.path("anomaly_level").asText("") match {
        case "high" => "高异常"; case "medium" => "中异常"; case "low" => "低异常"; case "normal" => "正常"; case x => x
      }
      val ans = s"用户 ${uidMatches.head}：评论数 ${an.path("review_count").asText(p.path("review_count").asText("-"))} 条，" +
        s"平均评分 ${p.path("avg_rating").asText("-")}，涉及商品 ${an.path("product_count").asText("-")} 个，" +
        s"UserRisk 风险分 ${an.path("user_risk_score").asText("-")}" +
        (if (lv.nonEmpty) s"，异常等级：$lv" else "") +
        (if (an.path("anomaly_reason").asText("").nonEmpty) s"，异常原因：${an.path("anomaly_reason").asText("")}" else "") +
        "。风险分是相对分级，建议结合评论明细人工复核。"
      return okAns(ans, res)
    }

    val asinMatches = "(?i)\\bB0[A-Z0-9]{8}\\b".r.findAllIn(q).map(_.toUpperCase).toSeq.distinct
    // 1-B. 两个 ASIN 的对比问题
    if (asinMatches.size >= 2 && (q.contains("对比") || q.contains("比较") || q.contains("哪个") || q.contains("区别") ||
      q.toLowerCase.contains("compare") || q.toLowerCase.contains(" vs "))) {
      val args = mapper.createObjectNode()
      args.put("asin1", asinMatches(0)); args.put("asin2", asinMatches(1))
      val res = run("compare_products", args)
      def brief(key: String): String = {
        val side = res.path(key)
        val p = side.path("product"); val r = side.path("risk"); val c = side.path("cluster")
        val title = p.path("title").asText(p.path("parent_asin").asText("")).take(40)
        val hasRisk = !r.isMissingNode && r.size() > 0 && !r.path("risk_level").asText("").isEmpty
        val riskTxt =
          if (hasRisk) s"风险等级 ${riskLevelZh(r.path("risk_level").asText())}，风险分 ${r.path("product_risk_score").asText("")}，低评分率 ${r.path("low_rating_ratio").asText("")}，异常比例 ${r.path("anomaly_ratio").asText("")}，评论数 ${r.path("review_count").asText("")}"
          else "暂无风险评估记录"
        val clusterTxt = if (c.path("cluster_label").asText("").nonEmpty) s"，聚类：${c.path("cluster_label").asText("")}" else ""
        s"${p.path("parent_asin").asText("")} $title：平均评分 ${p.path("average_rating").asText("-")}，$riskTxt$clusterTxt"
      }
      val ans = s"两个商品对比如下：\nA. ${brief("product1")}\nB. ${brief("product2")}\n" +
        "如需逐项图表对比，可到左侧“商品对比分析”页面查看雷达图、评分分布和趋势曲线。以上风险等级为相对分级，不等于商品实际故障概率。"
      return okAns(ans, res)
    }
    val asin = asinIn(q)
    val counting = Seq("多少", "几个", "几种", "几条", "几类", "数量", "总数", "总共", "一共").exists(q.contains)

    // 2. 指定 ASIN 的具体问题
    if (asin.nonEmpty) {
      if (q.contains("趋势") || q.contains("预测") || q.contains("未来") || q.contains("走势")) {
        val res = runWith("product_trend", "asin", asin)
        val preds = res.path("predictions")
        if (preds.size() == 0)
          return okAns(s"商品 $asin 暂时没有月度趋势预测结果（该实验只为评论量足够的商品生成预测）。", res)
        val lines = preds.elements().asScala.map { p =>
          s"${p.path("target_month").asText()}：实际 ${p.path("actual_review_count").asText()}，预测（持续/移动平均/线性/随机森林）${p.path("predicted_persistence").asText()}/${p.path("predicted_moving_average").asText()}/${p.path("predicted_linear").asText()}/${p.path("predicted_random_forest").asText()}"
        }.mkString("\n")
        return okAns(s"商品 $asin 的趋势预测：\n$lines", res)
      }
      if (counting && (q.contains("评论") || q.contains("评价"))) {
        val res = runWith("product_risk", "asin", asin)
        val r = res.path("risk")
        if (r.isNull || r.isMissingNode)
          return okAns(s"没有找到商品 $asin 的统计结果，可能是该 ASIN 不在当前 50 万条评论数据集中。", res)
        return okAns(s"商品 ${res.path("product_title").asText(asin)}（$asin）共有 ${r.path("review_count").asText("0")} 条评论，平均评分 ${r.path("avg_rating").asText("")}。", res)
      }
      if (q.contains("风险") || q.contains("质量") || q.contains("异常") || q.contains("刷") || q.contains("可信") || q.contains("靠谱")) {
        val res = runWith("product_risk", "asin", asin)
        val r = res.path("risk")
        if (r.isNull || r.isMissingNode)
          return okAns(s"没有找到商品 $asin 的风险评估结果，可能是评论数不足或该 ASIN 不在当前数据集中。", res)
        val ans = s"商品 ${res.path("product_title").asText(asin)}（$asin）当前为${riskLevelZh(r.path("risk_level").asText())}，综合风险分 ${r.path("product_risk_score").asText()}，" +
          s"低评分率 ${r.path("low_rating_ratio").asText()}，异常评论比例 ${r.path("anomaly_ratio").asText()}，重复评论比例 ${r.path("duplicate_ratio").asText()}，" +
          s"评论数 ${r.path("review_count").asText()}。风险原因：${r.path("risk_reason").asText("")}。注意风险等级是相对分级，不等于故障概率。"
        return okAns(ans, res)
      }
      if (q.contains("信息") || q.contains("介绍") || q.contains("价格") || q.contains("品牌") || q.contains("分类") || q.contains("详情") || q.contains("是什么")) {
        val res = runWith("product_info", "asin", asin)
        val info = res.path("info")
        if (info.isNull || info.isMissingNode)
          return okAns(s"没有找到商品 $asin 的基础信息。", res)
        return okAns(s"商品 ${info.path("title").asText(asin)}（$asin）：分类 ${info.path("main_category").asText("")}，平均评分 ${info.path("average_rating").asText("")}，评分数量 ${info.path("rating_number").asText("")}，价格 ${info.path("price").asText("未标注")}，品牌 ${info.path("store").asText("未标注")}。", res)
      }
    }

    // 3. 全局数量类问题
    if (counting && asin.isEmpty) {
      if (q.contains("用户") && (q.contains("异常") || q.contains("风险") || q.contains("可疑") || q.contains("刷"))) {
        val res = run("user_anomaly_summary", mapper.createObjectNode())
        return okAns(summarizeUsers(res), res)
      }
      if (q.contains("重复") && (q.contains("方法") || q.contains("怎么") || q.contains("如何") || q.contains("检测") || q.contains("原理"))) {
        val res = run("duplicate_summary", mapper.createObjectNode())
        return okAns(summarizeDuplicate(res), res)
      }
      if (q.contains("社区")) {
        val res = run("graph_summary", mapper.createObjectNode())
        return okAns(s"用户—商品二部图共识别出 ${res.path("communities").asText("0")} 个 Louvain 社区，${res.path("edges").asText("0")} 条边。", res)
      }
      if (q.contains("聚类") || q.contains("分群") || q.contains("簇") || q.contains("分成") || q.contains("分为")) {
        val res = run("cluster_summary", mapper.createObjectNode())
        val m = res.path("metrics")
        return okAns(s"商品 KMeans 聚类共分成 ${m.path("selected_k").asText("")} 个簇，轮廓系数 ${m.path("silhouette").asText("")}，参与商品 ${m.path("product_count").asText("")} 个。", res)
      }
      val res = run("get_overview", mapper.createObjectNode())
      def distText(field: String, key: String, kind: String): String =
        res.path(field).elements().asScala.map { r =>
          val k = r.path(key).asText()
          val label =
            if (kind == "risk") riskLevelZh(k)
            else if (kind == "anom") k match { case "high" => "高异常"; case "medium" => "中异常"; case "low" => "低异常"; case "normal" => "正常"; case x => x }
            else k
          s"$label ${r.path("cnt").asText()}"
        }.mkString("、")
      val ans =
        if (q.contains("分类") || q.contains("类别") || q.contains("品类") || (q.contains("种") && (q.contains("商品") || q.contains("产品")))) {
          val top = res.path("category_dist").elements().asScala.take(6)
            .map(r => s"${r.path("main_category").asText()}（${r.path("cnt").asText()} 个）").mkString("、")
          s"当前数据集共有 ${res.path("total_products").asText()} 个商品，覆盖 ${res.path("category_count").asText()} 个商品分类。商品数最多的分类：$top。"
        } else if (q.contains("异常") || q.contains("可疑") || q.contains("虚假")) {
          s"异常评论（中高等级）共 ${res.path("anomaly_total").asText()} 条，等级分布：${distText("anomaly_dist", "anomaly_level", "anom")}。"
        } else if (q.contains("重复")) {
          s"近重复评论对共 ${res.path("duplicate_pairs").asText()} 对。"
        } else if (q.contains("高风险") || q.contains("风险商品")) {
          s"高风险商品共 ${res.path("risk_high").asText()} 个，风险等级分布：${distText("risk_dist", "risk_level", "risk")}。"
        } else if (q.contains("用户")) {
          s"当前数据集共有 ${res.path("total_users").asText()} 个用户。"
        } else if (q.contains("评论") || q.contains("评价")) {
          s"当前数据集共有 ${res.path("total_reviews").asText()} 条评论，来自 ${res.path("total_users").asText()} 个用户、${res.path("total_products").asText()} 个商品。"
        } else summarizeOverview(res)
      return okAns(ans, res)
    }

    // 4. 实时预警
    if (q.contains("预警") || q.contains("警报") || q.contains("告警") || q.contains("flink") || q.contains("kafka") || q.contains("回放")) {
      val lim = parseLimit(q, 10)
      val res = runLimit("alerts_recent", lim)
      return okAns(summarizeAlerts(res), res)
    }

    // 5. 用户异常行为（放在评论异常之前，优先识别“异常用户/风险用户”）
    if ((q.contains("用户") || q.contains("账号") || q.contains("刷单") || q.contains("水军")) &&
      (q.contains("异常") || q.contains("风险") || q.contains("可疑") || q.contains("行为") || q.contains("刷") || q.contains("高频"))) {
      val lim = parseLimit(q, 10)
      val res = runLimit("user_anomaly_summary", lim)
      return okAns(summarizeUsers(res), res)
    }

    // 6. 近重复评论
    if (q.contains("重复") || q.contains("雷同") || q.contains("抄袭") || q.contains("复制粘贴")) {
      val res = run("duplicate_summary", mapper.createObjectNode())
      return okAns(summarizeDuplicate(res), res)
    }

    // 7. 情感分类模型（趋势/预测类问题不在此处理）
    val trendWords = q.contains("趋势") || q.contains("预测") || q.contains("走势") || q.contains("未来")
    if (!trendWords && (q.contains("情感") || q.contains("情绪") || q.contains("好评率") || q.contains("差评率") ||
      q.contains("积极") || q.contains("消极") || q.contains("准确率") || q.contains("macro") || q.contains("f1") ||
      q.contains("roc") || q.contains("auc") || q.contains("模型效果") || q.contains("分类效果") || q.contains("正向") || q.contains("负向"))) {
      val res = run("sentiment_summary", mapper.createObjectNode())
      return okAns(summarizeSentiment(res), res)
    }

    // 8. 图社区发现
    if (q.contains("社区") || q.contains("louvain") || q.contains("关系图") || q.contains("二部图") ||
      q.contains("图分析") || q.contains("节点") || q.contains("连通") || q.contains("团伙") || q.contains("网络结构")) {
      val res = run("graph_summary", mapper.createObjectNode())
      return okAns(summarizeGraph(res), res)
    }

    // 9. 商品聚类分群
    if (q.contains("聚类") || q.contains("分群") || q.contains("kmeans") || q.contains("k-means") || q.contains("簇") || q.contains("商品群")) {
      val res = run("cluster_summary", mapper.createObjectNode())
      return okAns(summarizeCluster(res), res)
    }

    // 10. 高风险商品排行
    if (q.contains("高风险") || q.contains("风险最高") || q.contains("最高风险") || q.contains("风险排行") || q.contains("哪些风险商品") || q.contains("风险商品")) {
      val lim = parseLimit(q, 10)
      val res = runLimit("top_risk_products", lim)
      return okAns(summarizeTopRisk(res), res)
    }

    // 11. 商品评分排行（最高/最低）
    if (q.contains("评分最高") || q.contains("评分最低") || q.contains("评价最高") || q.contains("评价最低")) {
      val lim = parseLimit(q, 10)
      val byMin = if (q.contains("最低")) "ASC" else "DESC"
      val sql =
        s"""SELECT p.parent_asin, COALESCE(pr.title, p.parent_asin) AS product_title, p.review_count, p.avg_rating, p.low_rating_ratio
           |FROM product_statistics p LEFT JOIN products pr ON p.parent_asin = pr.parent_asin
           |WHERE CAST(p.review_count AS INT) >= 5
           |ORDER BY CAST(p.avg_rating AS DOUBLE) $byMin, CAST(p.review_count AS INT) DESC LIMIT $lim""".stripMargin
      val res = runWith("query_sql", "sql", sql)
      val rows = res.path("rows").elements().asScala.zipWithIndex.map { case (r, i) =>
        s"${i + 1}. ${r.path("product_title").asText("").take(40)}（${r.path("parent_asin").asText("")}）：平均评分 ${r.path("avg_rating").asText("")}，评论数 ${r.path("review_count").asText("")}"
      }.mkString("\n")
      return okAns(s"按平均评分排序（评论数不少于 5 条）：\n$rows", res)
    }

    // 12. 热门商品排行（按时间/年份/月份提问时交给时间分布分支）
    val timeQuestion = q.contains("月") || q.contains("年") || q.contains("时间")
    if (!timeQuestion && (q.contains("评论最多") || q.contains("最多评论") || q.contains("最热门") || q.contains("热门商品") ||
      q.contains("卖得最好") || q.contains("销量最高") || q.contains("排行榜") || q.contains("排行") ||
      q.matches("(?is).*\\btop\\s*\\d+.*") || q.matches("(?is).*前[0-9一二两三四五六七八九十]+.*"))) {
      val lim = parseLimit(q, 10)
      val res = runLimit("top_products", lim)
      return okAns(summarizeTopProducts(res), res)
    }

    // 13. 趋势预测（未指定 ASIN）：模型效果与纳入预测的商品
    if (q.contains("趋势") || q.contains("预测") || q.contains("走势") || q.contains("未来")) {
      val res = run("trend_metrics", mapper.createObjectNode())
      return okAns(summarizeTrend(res), res)
    }

    // 14. 评论异常检测
    if (q.contains("异常") || q.contains("可疑评论") || q.contains("虚假评论") || q.contains("刷评")) {
      val res = run("anomaly_summary", mapper.createObjectNode())
      return okAns(summarizeAnomaly(res), res)
    }

    // 14-B. 评分分布
    if (q.contains("评分分布") || q.contains("星级分布") || q.contains("打分分布") || q.contains("评星分布")) {
      val res = runWith("query_sql", "sql",
        "SELECT rating_bucket, review_count, ratio FROM review_rating_statistics WHERE scope='all' AND rating_bucket <> 'all' ORDER BY rating_bucket")
      val lines = res.path("rows").elements().asScala.map { r =>
        val b = r.path("rating_bucket").asText("") match {
          case "low" => "低分（1-2 星）"; case "mid" => "中分（3 星）"; case "high" => "高分（4-5 星）"; case x => x
        }
        s"$b：${r.path("review_count").asText("")} 条（占比 ${r.path("ratio").asText("")}）"
      }.mkString("\n")
      return okAns(s"评论评分分布：\n$lines", res)
    }

    // 14-C. 评论时间分布
    if (q.contains("年份") || q.contains("每年") || q.contains("年度") || q.contains("哪一年") ||
      q.contains("时间分布") || q.contains("时间趋势") || q.contains("评论时间") ||
      ((q.contains("月度") || q.contains("月份") || q.contains("每月")) && q.contains("评论"))) {
      val gran = if (q.contains("月")) "month" else "year"
      val res = runWith("query_sql", "sql",
        s"SELECT period, review_count, avg_rating, low_rating_ratio FROM review_time_statistics WHERE granularity='$gran' ORDER BY period")
      val rows = res.path("rows").elements().asScala.toSeq
      val label = if (gran == "year") "年份" else "月份"
      val top = rows.sortBy(r => -scala.util.Try(r.path("review_count").asText("0").toDouble).getOrElse(0.0)).take(5)
        .map(r => s"${r.path("period").asText("")}（${r.path("review_count").asText("")} 条）").mkString("、")
      val first = rows.headOption.map(_.path("period").asText("")).getOrElse("")
      val last = rows.lastOption.map(_.path("period").asText("")).getOrElse("")
      return okAns(s"按${label}统计的评论量：共 ${rows.size} 个周期，时间跨度 $first 到 $last。评论量最多的 5 个${label}：$top。", res)
    }

    // 15. 总览
    if (q.contains("总览") || q.contains("概况") || q.contains("整体") || q.contains("总体") || q.contains("数据情况") ||
      q.contains("数据集") || q.contains("系统介绍") || q.contains("介绍一下") || q.contains("数据规模") || q.contains("统计一下")) {
      val res = run("get_overview", mapper.createObjectNode())
      return okAns(summarizeOverview(res), res)
    }

    // 16. 商品搜索
    if (q.contains("搜索") || q.contains("查找") || q.contains("找一下") || q.contains("找找") || q.contains("搜一下") ||
      q.contains("有没有") || q.contains("叫什么") || q.contains("找")) {
      val kw = q.replaceAll("(?i)(帮我|请|搜索一下|搜索|搜一下|查找|找一下|找找|有没有关于|有没有|叫什么|什么|相关的|相关|关于|有关|的|商品|产品|名字|吗|呢|？|\\?|。|，|,|哪个)", " ")
        .replaceAll("\\s+", " ").trim
      if (kw.nonEmpty) {
        val a = mapper.createObjectNode(); a.put("query", kw); a.put("limit", parseLimit(q, 8))
        val res = run("search_products", a)
        if (res.isArray && res.size() > 0) {
          val lines = res.elements().asScala.zipWithIndex.map { case (r, i) =>
            s"${i + 1}. ${r.path("product_title").asText("").take(50)}（${r.path("parent_asin").asText("")}）"
          }.mkString("\n")
          return okAns(s"找到 ${res.size()} 个相关商品：\n$lines\n可以继续问“商品 某个ASIN 的风险如何”或“这个商品有什么问题”。", res)
        }
      }
    }

    // 17. 默认：RAG 语义检索问答
    val args = mapper.createObjectNode()
    args.put("question", q)
    if (asin.nonEmpty) args.put("asin", asin)
    val res = run("rag_ask", args)
    val ans = res.path("answer").asText("")
    val evCount = res.path("evidence_count").asInt(0)
    if (evCount == 0) {
      val ov = run("get_overview", mapper.createObjectNode())
      return okAns(ans + "\n\n" + summarizeOverview(ov), res)
    }
    okAns(ans, res)
  }

  // ---------------- 大模型 Function Calling ----------------
  private def callLlm(messages: ArrayNode): JsonNode = {
    val body = mapper.createObjectNode()
    body.put("model", model)
    body.set[JsonNode]("messages", messages)
    body.put("temperature", 0.2)
    val toolsArr = body.putArray("tools")
    tools.foreach { t =>
      val o = toolsArr.addObject()
      o.put("type", "function")
      val f = o.putObject("function")
      f.put("name", t.name)
      f.put("description", t.description)
      f.set[JsonNode]("parameters", mapper.readTree(t.parameters))
    }
    body.put("tool_choice", "auto")
    val req = HttpRequest.newBuilder(URI.create(apiUrl))
      .timeout(Duration.ofSeconds(timeoutSeconds))
      .header("Content-Type", "application/json")
      .header("Authorization", "Bearer " + apiKey)
      .POST(HttpRequest.BodyPublishers.ofString(mapper.writeValueAsString(body), StandardCharsets.UTF_8))
      .build()
    val resp = chatHttp.send(req, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8))
    if (resp.statusCode() / 100 != 2)
      throw new RuntimeException(s"LLM HTTP ${resp.statusCode()}: ${resp.body().take(200)}")
    mapper.readTree(resp.body())
  }

  private def systemPrompt: String =
    """你是“电商评论可信度分析系统”的智能体助手，可以调用工具查询真实数据后回答用户问题。
      |
      |规则：
      |1. 涉及数据数字、分布、排行、具体商品时，必须先调用工具拿到真实结果，不得凭空编造。
      |2. 需要写 SQL 时只写 Spark SQL 只读查询；表名和字段可参考工具描述，也可以先 SHOW TABLES / DESCRIBE 查看。
      |3. 定性问题（商品优缺点、用户评价）优先调用 rag_ask，并保留证据里的关键原始信息。
      |4. 用简洁的中文回答，必要时用数字说明；说明“高风险”是相对风险分级，不等于故障概率。
      |5. 如果工具返回为空或报错，如实说明，不要补造数据。
      |""".stripMargin

  private def userMsg(content: String): ObjectNode = {
    val o = mapper.createObjectNode(); o.put("role", "user"); o.put("content", content); o
  }

  private def assistantMsg(content: String): ObjectNode = {
    val o = mapper.createObjectNode(); o.put("role", "assistant"); o.put("content", content); o
  }

  private def getHistory(sessionId: String): List[(String, String)] =
    if (sessionId == null || sessionId.isEmpty) Nil
    else synchronized {
      Option(history.get(sessionId)).map(_.toList).getOrElse(Nil)
    }

  private def addHistory(sessionId: String, user: String, assistant: String): Unit =
    if (sessionId != null && sessionId.nonEmpty) synchronized {
      val buf = history.computeIfAbsent(sessionId, _ => ArrayBuffer.empty[(String, String)])
      buf += ((user, assistant))
      while (buf.size > 6) buf.remove(0)
    }

  /** 后端重启后，用已保存的对话恢复该会话的上下文（putIfAbsent，已有内存不覆盖） */
  def seedHistory(sessionId: String, turns: Seq[(String, String)]): Unit = {
    if (sessionId != null && sessionId.nonEmpty && turns.nonEmpty) synchronized {
      history.putIfAbsent(sessionId, ArrayBuffer(turns: _*))
    }
  }

  def clearSession(sessionId: String): Unit = {
    if (sessionId != null && sessionId.nonEmpty) history.remove(sessionId)
  }

  // ---------------- 主入口 ----------------
  def chat(message: String, sessionId: String = ""): ObjectNode = {
    val q = Option(message).map(_.trim).getOrElse("")
    if (q.isEmpty) throw new IllegalArgumentException("message 不能为空")
    val started = System.currentTimeMillis()
    val steps = ArrayBuffer.empty[ObjectNode]
    var mode = "local_router"
    var answer = ""

    if (llmConfigured) {
      try {
        val messages = mapper.createArrayNode()
        val sys = mapper.createObjectNode(); sys.put("role", "system"); sys.put("content", systemPrompt)
        messages.add(sys)
        getHistory(sessionId).foreach { case (u, a) =>
          messages.add(userMsg(u)); messages.add(assistantMsg(a))
        }
        messages.add(userMsg(q))

        var finalContent = ""
        var done = false
        var round = 0
        while (!done && round < 6) {
          round += 1
          val resp = callLlm(messages)
          val msg = resp.path("choices").path(0).path("message")
          if (msg.isMissingNode) throw new RuntimeException("LLM 响应缺少 choices")
          val toolCalls = msg.path("tool_calls")
          if (toolCalls.isArray && toolCalls.size() > 0) {
            // 把助手的 tool_calls 消息原样加入上下文
            val am = mapper.createObjectNode()
            am.put("role", "assistant")
            if (!msg.path("content").isNull && !msg.path("content").isMissingNode)
              am.put("content", msg.path("content").asText(""))
            am.set[JsonNode]("tool_calls", toolCalls)
            messages.add(am)
            toolCalls.elements().asScala.foreach { tc =>
              val callId = tc.path("id").asText("")
              val name = tc.path("function").path("name").asText("")
              val argsStr = tc.path("function").path("arguments").asText("{}")
              val args = try mapper.readTree(argsStr) catch { case _: Throwable => mapper.createObjectNode() }
              val step = mapper.createObjectNode()
              step.put("tool", name)
              step.set[JsonNode]("args", args)
              val resultJson: JsonNode =
                try executeTool(name, args)
                catch { case e: Throwable =>
                  val err = mapper.createObjectNode()
                  err.put("error", Option(e.getMessage).getOrElse(e.getClass.getSimpleName))
                  err
                }
              step.put("result_preview", mapper.writeValueAsString(resultJson).take(600))
              steps += step
              val tm = mapper.createObjectNode()
              tm.put("role", "tool")
              tm.put("tool_call_id", callId)
              tm.put("content", mapper.writeValueAsString(resultJson).take(8000))
              messages.add(tm)
            }
          } else {
            finalContent = msg.path("content").asText("")
            done = true
          }
        }
        if (finalContent.trim.isEmpty) {
          // 模型在多轮工具调用后没有给出文字总结：用规则路由生成兜底摘要
          val (fallbackAns, _) = localRouter(q, steps)
          finalContent = fallbackAns
          mode = "llm_fallback_after_tools"
        } else {
          mode = "llm_function_calling"
        }
        answer = finalContent
      } catch {
        case e: Throwable =>
          System.err.println(s"[agent] LLM failed: ${e.getMessage}, fallback to local router")
          steps.clear()
          val (a, _) = localRouter(q, steps)
          answer = a
          mode = "local_router_fallback"
      }
    } else {
      val (a, _) = localRouter(q, steps)
      answer = a
      mode = "local_router"
    }

    addHistory(sessionId, q, answer)

    val root = mapper.createObjectNode()
    root.put("answer", answer)
    root.put("mode", mode)
    root.put("elapsed_ms", System.currentTimeMillis() - started)
    val stepsArr = root.putArray("steps")
    steps.foreach { s => stepsArr.add(s) }
    root.put("llm_configured", llmConfigured)
    root
  }
}
