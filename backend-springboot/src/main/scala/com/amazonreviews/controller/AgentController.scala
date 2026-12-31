package com.amazonreviews.controller

import com.amazonreviews.agent.AgentService
import com.amazonreviews.config.AiHistoryStore
import com.amazonreviews.entity.ApiResponse
import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import java.time.Instant
import scala.jdk.CollectionConverters._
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

  private def loadSaved(): Option[JsonNode] =
    AiHistoryStore.load("agent_last.json").flatMap { s =>
      try Some(mapper.readTree(s)) catch { case _: Throwable => None }
    }

  private def savedTurns(saved: JsonNode): Seq[(String, String)] = {
    val arr = saved.path("messages")
    if (!arr.isArray) Nil
    else arr.elements().asScala.toSeq.map { m =>
      (m.path("question").asText(""), m.path("answer").asText(""))
    }
  }

  @GetMapping(Array("/history"))
  def history(): String = {
    val saved = AiHistoryStore.load("agent_last.json")
      .filter(_.trim.startsWith("{"))
      .getOrElse("""{"session_id":"","messages":[]}""")
    ApiResponse.ok(saved)
  }

  @PostMapping(Array("/chat"))
  def chat(@RequestBody body: String): String = {
    try {
      val node = mapper.readTree(body)
      val message = node.path("message").asText("")
      val sessionId = node.path("session_id").asText("")
      val savedOpt = loadSaved()
      // 后端重启后恢复该会话的多轮上下文
      savedOpt.filter(s => s.path("session_id").asText("") == sessionId)
        .foreach(s => service.seedHistory(sessionId, savedTurns(s)))
      val result = service.chat(message, sessionId)
      val out = mapper.writeValueAsString(result)
      // 追加保存到最近对话记录，下次打开页面直接恢复
      try {
        val root = mapper.createObjectNode()
        root.put("session_id", sessionId)
        root.put("saved_at", Instant.now().toString)
        val arr = mapper.createArrayNode()
        savedOpt.filter(s => s.path("session_id").asText("") == sessionId)
          .map(_.path("messages")).filter(_.isArray)
          .foreach(n => n.elements().asScala.foreach(e => arr.add(e)))
        val turn = mapper.createObjectNode()
        turn.put("question", message)
        turn.put("answer", result.path("answer").asText(""))
        turn.put("mode", result.path("mode").asText(""))
        turn.put("elapsed_ms", result.path("elapsed_ms").asLong(0L))
        if (result.path("steps").isArray) turn.set[JsonNode]("steps", result.path("steps"))
        else turn.set("steps", mapper.createArrayNode())
        arr.add(turn)
        root.set[JsonNode]("messages", arr)
        AiHistoryStore.save("agent_last.json", mapper.writeValueAsString(root))
      } catch { case _: Throwable => }
      ApiResponse.ok(out)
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
      AiHistoryStore.delete("agent_last.json")
      ApiResponse.ok("{\"cleared\":true}")
    } catch {
      case e: Throwable => ApiResponse.err(400, Option(e.getMessage).getOrElse(e.getClass.getSimpleName))
    }
  }
}
