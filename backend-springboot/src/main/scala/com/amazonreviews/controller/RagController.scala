package com.amazonreviews.controller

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
      val result = service.ask(question, topK)
      ApiResponse.ok(mapper.writeValueAsString(result))
    } catch {
      case e: Throwable =>
        ApiResponse.err(400, Option(e.getMessage).getOrElse(e.getClass.getSimpleName))
    }
  }

  @GetMapping(Array("/status"))
  def status(): String = {
    val embed = com.amazonreviews.rag.EmbeddingService.get()
    ApiResponse.ok(ApiResponse.obj(
      ("index_counts", service.retriever.statusJson),
      ("embedding_model", ApiResponse.str(embed.modelName)),
      ("embedding_dim", embed.dimension.toString),
      ("llm_configured", (sys.env.getOrElse("LLM_API_KEY", "").nonEmpty).toString),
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
