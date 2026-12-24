package com.amazonreviews.controller

import com.amazonreviews.agent.AgentService
import com.amazonreviews.entity.ApiResponse
import com.fasterxml.jackson.databind.ObjectMapper
import org.springframework.web.bind.annotation._

/**
 * 智能体 API：
 *   GET  /api/agent/status  —— 运行模式、模型、可用工具数
 *   GET  /api/agent/tools   —— 工具清单
 *   POST /api/agent/chat    —— 对话（含工具调用步骤）
 *   POST /api/agent/clear   —— 清空会话记忆
 */
@RestController
@RequestMapping(Array("/api/agent"))
class AgentController(service: AgentService) {

  private val mapper = new ObjectMapper()

  @GetMapping(Array("/status"))
  def status: String = ApiResponse.ok(service.statusJson)

  @GetMapping(Array("/tools"))
  def tools: String = ApiResponse.ok(service.toolsJson)

  @PostMapping(Array("/chat"))
  def chat(@RequestBody body: String): String = {
    try {
      val node = mapper.readTree(body)
      val message = node.path("message").asText("")
      val sessionId = node.path("session_id").asText("")
      val result = service.chat(message, sessionId)
      ApiResponse.ok(mapper.writeValueAsString(result))
    } catch {
      case e: Throwable =>
        ApiResponse.err(400, Option(e.getMessage).getOrElse(e.getClass.getSimpleName))
    }
  }

  @PostMapping(Array("/clear"))
  def clear(@RequestBody body: String): String = {
    try {
      val node = mapper.readTree(body)
      service.clearSession(node.path("session_id").asText(""))
      ApiResponse.ok("{\"cleared\":true}")
    } catch {
      case e: Throwable => ApiResponse.err(400, Option(e.getMessage).getOrElse(e.getClass.getSimpleName))
    }
  }
}
