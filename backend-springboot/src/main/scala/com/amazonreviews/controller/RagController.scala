package com.amazonreviews.controller

import com.amazonreviews.config.AiHistoryStore
import com.amazonreviews.entity.ApiResponse
import com.amazonreviews.rag.{RagCorpusBuilder, RagService}
import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.spark.sql.SparkSession
import org.springframework.web.bind.annotation._

/**
 * RAG 智能问答 API。
 *   POST /api/rag/ask        —— 自然语言提问（混合检索 + 证据引用）
 *   GET  /api/rag/status     —— 知识库索引规模 / 向量模型
 *   POST /api/rag/build      —— 手动触发知识库构建（也走 /api/jobs/run?job=rag_build）
 */
@RestController
@RequestMapping(Array("/api/rag"))
class RagController(spark: SparkSession, hive: com.amazonreviews.service.HiveService) {

  private val mapper = new ObjectMapper()
  private lazy val service = new RagService(hive)

  @PostMapping(Array("/ask"))
  def ask(@RequestBody body: String): String = {
    try {
      val node = mapper.readTree(body)
      val question = node.path("question").asText("")
      val topK = Math.min(20, Math.max(3, node.path("topK").asInt(8)))
      val sessionId = node.path("session_id").asText("")
      val contextAsin = node.path("context_asin").asText("")
      val retrievalMode = node.path("retrieval_mode").asText("rrf")
      val result = service.ask(question, topK, sessionId, contextAsin, retrievalMode)
      val out = mapper.writeValueAsString(result)
      AiHistoryStore.save("rag_last.json", out)
      ApiResponse.ok(out)
    } catch {
      case e: Throwable =>
        ApiResponse.err(400, Option(e.getMessage).getOrElse(e.getClass.getSimpleName))
    }
  }

  /** 上一次 RAG 问答结果（页面下次打开直接恢复显示） */
  @GetMapping(Array("/last"))
  def last(): String = ApiResponse.ok(AiHistoryStore.load("rag_last.json").getOrElse("null"))

  /** 商品名模糊搜索（用户记不住 ASIN 时点选用） */
  @GetMapping(Array("/products/search"))
  def searchProducts(@RequestParam(name = "q") q: String,
                     @RequestParam(name = "limit", defaultValue = "8") limit: Int): String = {
    val items = service.searchProducts(q, Math.min(20, limit))
    ApiResponse.ok(ApiResponse.arr(items.map { m =>
      Map(
        "parent_asin" -> m.getOrElse("parent_asin", ""),
        "product_title" -> m.getOrElse("product_title", ""),
        "review_count" -> m.getOrElse("review_count", "0"),
        "avg_rating" -> m.getOrElse("avg_rating", "")
      )
    }))
  }

  /** 证据充足商品快捷入口（评论数较多的热门商品 + 耳机/音频类商品） */
  @GetMapping(Array("/products/featured"))
  def featuredProducts(@RequestParam(name = "limit", defaultValue = "8") limit: Int): String = {
    val n = Math.min(10, Math.max(4, limit))
    ApiResponse.ok(ApiResponse.arr(service.featuredProducts(n).map { m =>
      Map(
        "parent_asin" -> m.getOrElse("parent_asin", ""),
        "product_title" -> m.getOrElse("product_title", ""),
        "review_count" -> m.getOrElse("review_count", "0"),
        "avg_rating" -> m.getOrElse("avg_rating", ""),
        "group" -> m.getOrElse("group", "")
      )
    }))
  }

  @GetMapping(Array("/status"))
  def status(): String = {
    val embed = com.amazonreviews.rag.EmbeddingService.get()
    // 评论向量化覆盖率（构建时写入 metrics.json；缺失时为 null）
    val coverage = scala.util.Try {
      new String(java.nio.file.Files.readAllBytes(
        RagCorpusBuilder.IndexRoot.resolve("reviews").resolve("metrics.json")), "UTF-8")
    }.getOrElse("null")
    ApiResponse.ok(ApiResponse.obj(
      ("index_counts", service.retriever.statusJson),
      ("embedding_model", ApiResponse.str(embed.modelName)),
      ("embedding_dim", embed.dimension.toString),
      ("embedding_is_onnx", com.amazonreviews.rag.EmbeddingService.isOnnx.toString),
      ("review_vector_coverage", coverage),
      ("llm_configured", com.amazonreviews.config.LlmConfig.configured.toString),
      ("index_dir", ApiResponse.str(RagCorpusBuilder.IndexRoot.toString))
    ))
  }

  @PostMapping(Array("/build"))
  def build(): String = {
    // 同步构建（商品/分析结果量小）；50 万评论建议走 /api/jobs/run?job=rag_build 异步
    try {
      val msg = RagCorpusBuilder.run(spark)
      ApiResponse.ok(ApiResponse.str(msg))
    } catch {
      case e: Throwable =>
        ApiResponse.err(500, Option(e.getMessage).getOrElse(e.getClass.getSimpleName))
    }
  }
}
