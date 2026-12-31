package com.amazonreviews.config

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths}
import scala.jdk.CollectionConverters._

/**
 * 大模型（OpenAI 兼容接口）统一配置。
 *
 * 读取顺序：进程环境变量 > 项目根目录 .env > 代码默认值。
 * 这样在 IDEA 直接运行、mvn spring-boot:run 或 Docker Compose 下都能拿到同一份配置，
 * 密钥不会写入源码或版本库（.env 已加入 .gitignore）。
 */
object LlmConfig {

  private val defaultBase = "https://api.xiaomimimo.com/v1"
  private val defaultModel = "mimo-v2.6-flash"

  private def envCandidates: Seq[Path] = {
    val cwd = Paths.get(System.getProperty("user.dir", ".")).toAbsolutePath.normalize()
    Seq(
      Option(System.getenv("AMAZON_REVIEWS_ENV_FILE")).filter(_.trim.nonEmpty).map(Paths.get(_)),
      Some(cwd.resolve(".env")),
      Option(cwd.getParent).map(_.resolve(".env")),
      Option(cwd.getParent).filter(_.getFileName != null).flatMap(p => Option(p.getParent)).map(_.resolve(".env")),
      Some(Paths.get("D:/AmazonReviews/.env"))
    ).flatten.distinct
  }

  private def parseEnvFile(path: Path): Map[String, String] = {
    try {
      val entries = Files.readAllLines(path, StandardCharsets.UTF_8).asScala.flatMap { raw =>
        val line = raw.trim
        if (line.isEmpty || line.startsWith("#")) None
        else {
          val idx = line.indexOf('=')
          if (idx <= 0) None
          else {
            val key = line.substring(0, idx).trim.stripPrefix("export ").trim
            var value = line.substring(idx + 1).trim
            if (value.length >= 2 && ((value.startsWith("\"") && value.endsWith("\"")) ||
              (value.startsWith("'") && value.endsWith("'")))) {
              value = value.substring(1, value.length - 1)
            }
            Some(key -> value)
          }
        }
      }
      entries.toMap
    } catch {
      case _: Exception => Map.empty[String, String]
    }
  }

  private val dotEnv: Map[String, String] =
    envCandidates.iterator.find(p => Files.isRegularFile(p)).map(parseEnvFile).getOrElse(Map.empty)

  def get(key: String): Option[String] =
    sys.env.get(key).map(_.trim).filter(_.nonEmpty).orElse(dotEnv.get(key).map(_.trim).filter(_.nonEmpty))

  def getOrElse(key: String, default: String): String = get(key).getOrElse(default)

  val apiKey: String = getOrElse("LLM_API_KEY", "")
  val apiBase: String = getOrElse("LLM_API_BASE", defaultBase).replaceAll("/+$", "")
  val model: String = getOrElse("LLM_MODEL", defaultModel)
  val apiUrl: String = getOrElse("LLM_API_URL", s"$apiBase/chat/completions")
  val timeoutSeconds: Int = get("LLM_TIMEOUT_SECONDS").flatMap(v => scala.util.Try(v.toInt).toOption).getOrElse(90)

  def configured: Boolean = apiKey.nonEmpty
}
