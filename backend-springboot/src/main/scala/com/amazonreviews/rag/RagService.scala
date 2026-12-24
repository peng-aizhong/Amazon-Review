package com.amazonreviews.rag

import java.net.URI
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.nio.charset.StandardCharsets
import java.time.{Duration, Instant}

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import com.fasterxml.jackson.databind.node.{ArrayNode, ObjectNode}

/**
 * RAG 问答编排：意图识别 → 混合检索 → 证据构建 → LLM/抽取式生成。
 *
 * LLM 约束（Prompt 硬规则）：
 *  1) 只根据检索证据回答事实性问题；2) 不得编造商品属性、评论和风险分数；
 *  3) 找不到证据时明确说明；4) 评论观点不当客观事实；5) 给出证据来源编号。
 * 未配置 LLM_API_KEY 时使用可审计的抽取式回答（直接引用证据原文拼接，零编造）。
 */
class RagService(hive: com.amazonreviews.service.HiveService) {

  private val mapper = new ObjectMapper()
  val retriever = new HybridRetriever()

  private val apiKey = sys.env.getOrElse("LLM_API_KEY", "").trim
  private val apiBase = sys.env.getOrElse("LLM_API_BASE", "https://api.deepseek.com/v1").replaceAll("/+$", "")
  private val model = sys.env.getOrElse("LLM_MODEL", "deepseek-chat").trim
  private val apiUrl = sys.env.getOrElse("LLM_API_URL", s"$apiBase/chat/completions")

  // ---------- 意图识别 ----------
  case class Intent(
      asins: Seq[String],        // 问题中的商品编号
      kind: String,              // product_qa | review_evidence | compare | risk | recommend
      keywords: String,          // 检索关键词（去掉 ASIN 后的问题）
      lowRatingOnly: Boolean     // 是否聚焦低分/负面
  )

  private val AsinPattern = "(?i)\\bB0[A-Z0-9]{8}\\b".r

  def parseIntent(question: String): Intent = {
    val asins = AsinPattern.findAllIn(question).map(_.toUpperCase).toSeq.distinct.take(2)
    val q = question.toLowerCase
    val lowRating = Seq("问题", "缺点", "差评", "低分", "不满", "投诉", "质量",
      "problem", "issue", "complaint", "bad", "poor", "defect", "negative").exists(q.contains)
    val kind =
      if (asins.size >= 2 || q.contains("对比") || q.contains("比较") || q.contains("compare") || q.contains(" vs ")) "compare"
      else if (lowRating || q.contains("风险") || q.contains("质量") || q.contains("risk") || q.contains("异常")) "risk"
      else if (q.contains("推荐") || q.contains("值得") || q.contains("recommend") || q.contains("worth")) "recommend"
      else if (q.contains("评价") || q.contains("评论") || q.contains("怎么说") || q.contains("review")) "review_evidence"
      else "product_qa"
    val keywords = AsinPattern.replaceAllIn(question, " ").trim
    Intent(asins, kind, keywords, lowRating && kind != "compare")
  }

  // ---------- 会话记忆（多轮对话：记住上文商品，"这款/它"自动指代） ----------
  private val sessions = new java.util.concurrent.ConcurrentHashMap[String, (String, String)]()

  def sessionContext(sessionId: String): (String, String) =
    if (sessionId == null || sessionId.isEmpty) ("", "")
    else Option(sessions.get(sessionId)).getOrElse(("", ""))

  def searchProducts(q: String, limit: Int): Seq[Map[String, String]] =
    hive.searchProducts(q, limit)

  // ---------- 主入口 ----------
  def ask(question: String, topK: Int = 8, sessionId: String = "",
          contextAsin: String = "", retrievalMode: String = "rrf"): ObjectNode = {
    val mode = Seq("bm25", "vec", "rrf", "rrf_rerank")
      .find(_ == retrievalMode).getOrElse("rrf")
    val q = Option(question).map(_.trim).getOrElse("")
    if (q.isEmpty) throw new IllegalArgumentException("question 不能为空")
    val intent = parseIntent(q)
    val embed = EmbeddingService.get()
    // 中文问题 → 补充英文检索词（向量模型与语料均为英文）
    val searchText = QueryNormalizer.normalize(q)
    val qvec = embed.embedOne(searchText)

    // 检索路由：商品知识 + 评论证据 + 分析结果 三路
    var asinFilter = intent.asins.headOption.getOrElse("")
    val kw = QueryNormalizer.normalize(intent.keywords)

    // 商品定位优先级：问题内 ASIN > 用户点选商品(contextAsin) > 品类/品牌词匹配 > 会话上文
    val pronoun = Seq("这款", "该商品", "此商品", "这个商品", "它", "it ", "this product")
      .exists(p => q.toLowerCase.contains(p))
    var locatedBy = ""
    var fromContext = false
    if (asinFilter.isEmpty && contextAsin.nonEmpty && contextAsin.matches("[A-Za-z0-9]{5,20}")) {
      asinFilter = contextAsin.toUpperCase
      locatedBy = "用户选择的商品"
    }
    if (asinFilter.isEmpty) {
      val locWords = QueryNormalizer.locationTerms(q)
      // 连续英文词组（如 "Amazon Basics" / "Midland WR120"）整体参与匹配，避免拆词后选错商品
      val phrases = "[A-Za-z][A-Za-z0-9]*(?: [A-Za-z0-9]+)+".r
        .findAllIn(q).map(_.trim).toSeq.map(_.toLowerCase)
      val terms = (phrases ++ locWords.map(_.toLowerCase)).distinct.take(8)
      // 对全量 2.1 万商品标题打分（避免 searchProducts 取 top5 被长度截断把目标商品筛掉）：
      // 命中的定位词越多越好；并列时标题短者优先
      if (terms.nonEmpty) {
        try {
          val titles = hive.productTitles
          val best = titles.toSeq.map { case (asin, title) =>
            val tl = if (title == null) "" else title.toLowerCase
            val hits = terms.count(t => t.nonEmpty && tl.contains(t))
            // 品牌/型号词出现在标题开头 → 更可能是该商品本体，而不是"兼容 XX"的配件
            val sw = if (terms.exists(t => t.length >= 3 && tl.startsWith(t))) 1 else 0
            (hits, sw, tl.length, asin)
          }.filter(_._1 >= 1).sortBy(t => (-t._1, -t._2, t._3)).headOption
          best.foreach { case (_, _, _, a) =>
            asinFilter = a
            locatedBy = Option(titles.getOrElse(a, "")).getOrElse("")
          }
        } catch { case e: Throwable => System.err.println(s"[rag] locate fail: ${e.getMessage}") }
      }
    }
    if (asinFilter.isEmpty) {
      val (lastAsin, lastTitle) = sessionContext(sessionId)
      if (lastAsin.nonEmpty) {
        asinFilter = lastAsin
        locatedBy = lastTitle
        fromContext = true
      }
    }

    val productHits =
      if (asinFilter.nonEmpty) retriever.search("products", kw, qvec, asinFilter, topK = 3)
      else retriever.search("products", kw, qvec, topK = 3)
    val reviewHits = retriever.search("reviews", kw, qvec,
      asinFilter = asinFilter, lowRatingOnly = intent.lowRatingOnly, topK = topK, mode = mode)
    val analysisHits =
      if (asinFilter.nonEmpty) retriever.search("analysis", kw, qvec, asinFilter, topK = 3)
      else retriever.search("analysis", kw, qvec, topK = 2)

    // 对比意图：补齐第二个商品
    var productHits2: Seq[HybridRetriever#Hit] = Nil
    var reviewHits2: Seq[HybridRetriever#Hit] = Nil
    if (intent.kind == "compare" && intent.asins.size >= 2) {
      val a2 = intent.asins(1)
      productHits2 = retriever.search("products", kw, qvec, a2, topK = 2)
      reviewHits2 = retriever.search("reviews", kw, qvec, a2, topK = 5)
    }

    // 指代词问题且未能定位商品：不返回语义乱抓的商品卡，明确要求补 ASIN
    val ambiguous = asinFilter.isEmpty && pronoun
    val evidence =
      if (ambiguous) Nil
      else (productHits ++ analysisHits ++ reviewHits ++ productHits2 ++ reviewHits2).distinctBy(_.id)

    // 商品卡片（含图片）
    val productCards =
      if (ambiguous) Nil
      else (intent.asins ++ productHits.map(_.asin).distinct.take(2)).distinct
        .filter(_.nonEmpty).take(2).map(productCard)

    val answer = generateAnswer(q, intent, evidence, productCards, ambiguous, asinFilter, locatedBy)

    // 补充说明：定位到的商品 / 会话沿用 / 评论索引尚未覆盖
    val notes = scala.collection.mutable.ArrayBuffer[String]()
    if (fromContext) notes += s"（沿用上文商品：${locatedBy.take(50)}）"
    else if (locatedBy.nonEmpty && locatedBy != "用户选择的商品")
      notes += s"（已根据问题关键词定位到商品：${locatedBy.take(60)}，如不对请点选上方商品或提供 ASIN）"
    if (asinFilter.nonEmpty && reviewHits.isEmpty && !ambiguous)
      notes += "（该商品的评论证据暂未检索到——评论知识库 50 万条仍在构建中，或换个关键词试试）"
    // 数据集收录数 < 商品页评论数时，解释为什么证据少
    productCards.headOption.foreach { pc =>
      val pageTotal = scala.util.Try(pc.path("rating_number").asText("0").toDouble).getOrElse(0.0)
      val inDataset = scala.util.Try(pc.path("dataset_review_count").asText("0").toDouble).getOrElse(0.0)
      if (pageTotal > inDataset + 1 && inDataset > 0)
        notes += s"（商品页显示 ${pageTotal.toInt} 条评论，但本数据集 50 万条抽样仅收录其中 ${inDataset.toInt} 条，" +
          "以上证据来自已收录评论；评论少不等于商品口碑差）"
    }
    val finalAnswer = answer._2 + (if (notes.nonEmpty) "\n\n" + notes.mkString("\n") else "")

    // 记住本次商品，供下一轮"这款/它"指代
    if (sessionId.nonEmpty && asinFilter.nonEmpty)
      sessions.put(sessionId, (asinFilter, locatedBy))

    val root = mapper.createObjectNode()
    root.put("question", q)
    root.put("intent", intent.kind)
    root.put("mode", answer._1)
    root.put("answer", finalAnswer)
    root.put("located_by", locatedBy)
    root.put("context_asin", asinFilter)
    root.put("context_title", locatedBy)
    root.put("generated_at", Instant.now().toString)
    root.put("embedding_model", embed.modelName)
    root.put("retrieval", mode)
    root.put("limitation", "答案仅基于检索到的评论证据与分析结果，评论中的观点不代表客观事实。")
    val evArr = mapper.createArrayNode()
    evidence.foreach { h => evArr.add(evidenceNode(h)) }
    root.set[JsonNode]("evidence", evArr)
    val pcArr = mapper.createArrayNode()
    productCards.foreach { pc => pcArr.add(pc) }
    root.set[JsonNode]("products", pcArr)
    root
  }

  // ---------- 证据节点 ----------
  private def evidenceNode(h: HybridRetriever#Hit): ObjectNode = {
    val n = mapper.createObjectNode()
    n.put("id", h.id)
    n.put("doc_type", h.docType)
    n.put("asin", h.asin)
    n.put("title", h.title)
    n.put("body", if (h.body.nonEmpty) h.body else h.text)
    n.put("rating", h.rating)
    n.put("review_date", h.reviewDate)
    n.put("helpful_vote", h.helpfulVote)
    n.put("verified_purchase", h.verified)
    n.put("rrf_score", h.rrfScore)
    n.put("source", if (h.docType == "review") "评论原文" else if (h.docType == "analysis") "算法分析结果" else "商品知识")
    n
  }

  // ---------- 商品卡片 ----------
  private def productCard(asin: String): ObjectNode = {
    val n = mapper.createObjectNode()
    n.put("asin", asin)
    // 标题/评分：Lucene 优先，Hive 兜底
    val prodHit = retriever.search("products", "", null, asin, topK = 1).headOption
    prodHit.foreach { h =>
      // text 文本包含商品结构化信息，直接截取
      n.put("title", h.title)
    }
    try {
      val rows = hive.query(
        s"""SELECT title, average_rating, rating_number, price, store, main_category
           |FROM products WHERE parent_asin='$asin' LIMIT 1""".stripMargin)
      rows.headOption.foreach { r =>
        if (n.path("title").asText("").isEmpty) n.put("title", r.getOrElse("title", ""))
        n.put("average_rating", r.getOrElse("average_rating", ""))
        n.put("rating_number", r.getOrElse("rating_number", ""))
        n.put("price", r.getOrElse("price", ""))
        n.put("store", r.getOrElse("store", ""))
        n.put("main_category", r.getOrElse("main_category", ""))
      }
    } catch { case e: Throwable => System.err.println(s"[rag] product meta fail: ${e.getMessage}") }
    // 数据集收录评论数（可能远小于商品页 rating_number）
    try {
      val cnt = hive.countOf(s"SELECT count(*) FROM reviews WHERE parent_asin='$asin'")
      n.put("dataset_review_count", cnt.getOrElse("0"))
    } catch { case e: Throwable => System.err.println(s"[rag] review count fail: ${e.getMessage}") }
    // 图片：product_images 表（恢复的商品图片）
    try {
      val imgs = hive.query(
        s"""SELECT image_url, hi_res, thumb FROM product_images
           |WHERE parent_asin='$asin' AND is_primary=true LIMIT 1""".stripMargin)
      val all = if (imgs.nonEmpty) imgs else hive.query(
        s"""SELECT image_url, hi_res, thumb FROM product_images
           |WHERE parent_asin='$asin' ORDER BY image_index LIMIT 3""".stripMargin)
      val arr = mapper.createArrayNode()
      all.foreach { r =>
        val img = mapper.createObjectNode()
        img.put("image_url", r.getOrElse("image_url", ""))
        img.put("hi_res", r.getOrElse("hi_res", ""))
        img.put("thumb", r.getOrElse("thumb", ""))
        arr.add(img)
      }
      n.set[JsonNode]("images", arr)
    } catch { case e: Throwable => System.err.println(s"[rag] images fail: ${e.getMessage}") }
    n
  }

  // ---------- 答案生成 ----------
  private def systemPrompt: String =
    """你是 Amazon Electronics 商品问答助手，基于检索到的商品知识、用户评论和算法分析结果回答。
      |
      |强制规则：
      |1. 只能根据提供的检索证据回答，不得编造商品属性、评论内容、风险分数或预测值。
      |2. 证据不足时明确说"检索到的证据不足以回答"，不要猜测。
      |3. 评论是用户的个人观点，引用时说"有用户提到/评论指出"，不作为客观事实断言。
      |4. 算法分析结果（风险分、异常标记）是模型计算输出，要注明"系统分析显示"。
      |5. 涉及具体结论时给出证据编号如 [证据1]，便于用户核验。
      |6. 回答用简体中文，直接、简洁，不要复述规则。
      |""".stripMargin

  private def generateAnswer(
      question: String,
      intent: Intent,
      evidence: Seq[HybridRetriever#Hit],
      productCards: Seq[ObjectNode],
      ambiguous: Boolean,
      asinFilter: String,
      locatedBy: String
  ): (String, String) = {
    if (ambiguous) {
      return ("extractive_fallback",
        "问题中提到「这款商品」，但我还不知道您指的是哪一款。三种方式告诉我：" +
          "① 在上方搜索框输入商品名，点选要问的商品；" +
          "② 直接写商品英文名或品类品牌（如「JBL 蓝牙音箱」）；" +
          "③ 提供商品编号（ASIN）。选定后再问，例如「这款商品有哪些主要问题？」")
    }
    if (evidence.isEmpty) {
      return ("extractive_fallback",
        "检索到的证据不足以回答这个问题。可以尝试：提供商品编号（ASIN，如 B00YT6XQSE）指定商品，" +
          "或换一种问法（如「这款商品有哪些问题」「用户对续航的评价」）。")
    }
    if (apiKey.nonEmpty) {
      callLlm(question, intent, evidence, productCards) match {
        case Right(ans) => return ("external_llm", ans)
        case Left(err) =>
          System.err.println(s"[rag] LLM failed: $err, fallback extractive")
      }
    }
    ("extractive_fallback", extractiveAnswer(intent, evidence, productCards))
  }

  private def evidenceForPrompt(evidence: Seq[HybridRetriever#Hit]): String = {
    val sb = new StringBuilder
    evidence.zipWithIndex.foreach { case (h, i) =>
      val kind = if (h.docType == "review") "评论" else if (h.docType == "analysis") "算法分析" else "商品信息"
      sb.append(s"[证据${i + 1}|$kind|ASIN:${h.asin}")
      if (h.rating.nonEmpty) sb.append(s"|评分:${h.rating}星")
      if (h.reviewDate.nonEmpty) sb.append(s"|${h.reviewDate}")
      sb.append("]\n")
      val text = if (h.body.nonEmpty && h.docType == "review")
        s"标题:${h.title} 正文:${h.body}" else h.text
      sb.append(text.take(600)).append("\n\n")
    }
    sb.toString
  }

  private def callLlm(
      question: String,
      intent: Intent,
      evidence: Seq[HybridRetriever#Hit],
      productCards: Seq[ObjectNode]
  ): Either[String, String] = {
    try {
      val req = mapper.createObjectNode()
      req.put("model", model)
      req.put("temperature", 0.2)
      req.put("max_tokens", 800)
      val messages = req.putArray("messages")
      val sys = messages.addObject()
      sys.put("role", "system")
      sys.put("content", systemPrompt)
      val user = messages.addObject()
      user.put("role", "user")
      user.put("content", s"用户问题：${question.take(500)}\n\n检索证据：\n${evidenceForPrompt(evidence)}")

      val client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(15)).build()
      val request = HttpRequest.newBuilder(URI.create(apiUrl))
        .timeout(Duration.ofSeconds(60))
        .header("Authorization", s"Bearer $apiKey")
        .header("Content-Type", "application/json")
        .POST(HttpRequest.BodyPublishers.ofString(mapper.writeValueAsString(req), StandardCharsets.UTF_8))
        .build()
      val resp = client.send(request, HttpResponse.BodyHandlers.ofString())
      if (resp.statusCode() < 200 || resp.statusCode() >= 300)
        return Left(s"HTTP ${resp.statusCode()}: ${resp.body().take(200)}")
      val content = mapper.readTree(resp.body()).path("choices").path(0).path("message").path("content").asText("")
      if (content.trim.isEmpty) Left("empty content") else Right(content.trim)
    } catch {
      case e: Throwable => Left(Option(e.getMessage).getOrElse(e.getClass.getSimpleName))
    }
  }

  /** 抽取式回答：直接组织证据原文，不生成新事实 */
  private def extractiveAnswer(
      intent: Intent,
      evidence: Seq[HybridRetriever#Hit],
      productCards: Seq[ObjectNode]
  ): String = {
    val sb = new StringBuilder
    val reviews = evidence.filter(_.docType == "review")
    val analyses = evidence.filter(_.docType == "analysis")
    val prods = evidence.filter(_.docType == "product")

    prods.headOption.foreach { p =>
      sb.append(s"商品信息：${p.title.take(120)}（ASIN: ${p.asin}）。")
      p.text.split("\n").filter(l => l.contains("平均评分") || l.contains("价格") || l.contains("评分数量"))
        .foreach(l => sb.append(l).append("；"))
      sb.append("\n\n")
    }

    if (reviews.nonEmpty) {
      val neg = reviews.filter(r => scala.util.Try(r.rating.toDouble).getOrElse(5.0) <= 2.5)
      val pos = reviews.filter(r => scala.util.Try(r.rating.toDouble).getOrElse(0.0) >= 4.0)
      sb.append(s"评论证据（共${reviews.size}条）：\n")
      if (neg.nonEmpty) {
        sb.append("负面反馈：\n")
        neg.take(3).zipWithIndex.foreach { case (r, i) =>
          val snippet = (if (r.title.nonEmpty) r.title + " — " else "") + r.body.take(140)
          sb.append(s"  [证据${evidence.indexOf(r) + 1}] ${r.rating}星（${r.reviewDate}）：$snippet\n")
        }
      }
      if (pos.nonEmpty) {
        sb.append("正面评价：\n")
        pos.take(2).zipWithIndex.foreach { case (r, i) =>
          val snippet = (if (r.title.nonEmpty) r.title + " — " else "") + r.body.take(140)
          sb.append(s"  [证据${evidence.indexOf(r) + 1}] ${r.rating}星（${r.reviewDate}）：$snippet\n")
        }
      }
    }

    if (analyses.nonEmpty) {
      sb.append("\n系统分析结果（模型计算输出）：\n")
      analyses.take(2).foreach { a =>
        sb.append("  " + a.text.split("\n").take(12).mkString("；").take(300) + "\n")
      }
    }

    sb.append("\n说明：以上均为检索到的原始证据摘录。评论属于用户个人观点；分析指标为算法输出，" +
      "风险分级是相对指标，不代表已证实的商品故障或虚假评论。")
    sb.toString
  }
}
