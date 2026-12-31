package com.amazonreviews.controller

import com.amazonreviews.config.AiHistoryStore
import com.amazonreviews.entity.ApiResponse
import com.amazonreviews.service.ProductRagService
import com.fasterxml.jackson.databind.ObjectMapper
import org.springframework.web.bind.annotation._

@RestController
@RequestMapping(Array("/api/ai"))
class AiExplanationController(service: ProductRagService) {

  private val mapper = new ObjectMapper()

  @GetMapping(Array("/status"))
  def status: String = {
    val (configured, model, endpoint) = service.status
    ApiResponse.ok(ApiResponse.obj(
      ("external_api_configured", configured.toString),
      ("model", ApiResponse.str(model)),
      ("endpoint", ApiResponse.str(endpoint))
    ))
  }

  /** 上一次商品风险 AI 解释（含商品 ASIN 与完整结果） */
  @GetMapping(Array("/product-risk/last"))
  def last(): String = ApiResponse.ok(AiHistoryStore.load("risk_explain_last.json").getOrElse("null"))

  @PostMapping(Array("/product-risk/explain"))
  def explain(@RequestBody body: String): String = {
    try {
      val request = mapper.readTree(body)
      val asin = request.path("asin").asText("")
      val question = request.path("question").asText("")
      val result = service.explain(asin, question)
      val out = mapper.writeValueAsString(result)
      val saved = mapper.createObjectNode()
      saved.put("asin", asin)
      saved.set[com.fasterxml.jackson.databind.JsonNode]("result", result)
      AiHistoryStore.save("risk_explain_last.json", mapper.writeValueAsString(saved))
      ApiResponse.ok(out)
    } catch {
      case e: Throwable =>
        ApiResponse.err(400, Option(e.getMessage).getOrElse(e.getClass.getSimpleName))
    }
  }
}
