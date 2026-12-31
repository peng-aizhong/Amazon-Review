package com.amazonreviews.config

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths, StandardOpenOption}

/**
 * 大模型相关页面的最近一次运行结果落盘（RAG 问答、Agent 对话、商品风险 AI 解释）。
 * 页面下次打开时由前端自动读取并恢复，刷新或重启后端都不会丢失。
 */
object AiHistoryStore {
  private val dir = Paths.get(sys.env.getOrElse("AI_HISTORY_DIR", "D:\\AmazonReviews\\data\\ai_history"))

  private def path(name: String) = dir.resolve(name)

  def save(name: String, content: String): Unit = synchronized {
    try {
      Files.createDirectories(dir)
      Files.write(path(name), content.getBytes(StandardCharsets.UTF_8),
        StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING)
    } catch { case _: Throwable => /* 保存失败不影响主流程 */ }
  }

  def load(name: String): Option[String] = synchronized {
    try {
      val p = path(name)
      if (Files.isRegularFile(p)) Some(new String(Files.readAllBytes(p), StandardCharsets.UTF_8)) else None
    } catch { case _: Throwable => None }
  }

  def delete(name: String): Unit = synchronized {
    try Files.deleteIfExists(path(name)) catch { case _: Throwable => }
  }
}
