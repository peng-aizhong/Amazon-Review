package com.amazonreviews.controller

import java.util.concurrent.{ConcurrentHashMap, ConcurrentLinkedDeque}

import com.amazonreviews.entity.ApiResponse
import com.amazonreviews.service.HiveService
import org.apache.spark.sql.SparkSession
import org.springframework.web.bind.annotation._

/**
 * 第九模块：Hive SQL 在线分析与可视化工作台。
 *
 * 安全约束：
 *  - 仅允许 SELECT / SHOW / DESCRIBE / WITH / EXPLAIN 查询
 *  - 禁止 DDL/DML（校验时会剥离注释与字符串字面量，避免误伤）
 *  - 默认 LIMIT 1000 行（未自带 LIMIT 时注入/包裹）
 */
@RestController
@RequestMapping(Array("/api/hive"))
class HiveController(spark: SparkSession, hive: HiveService) {

  private val queryHistory = new ConcurrentLinkedDeque[Map[String, String]]()
  private val MaxRows = 1000

  private val Forbidden = Seq(
    "INSERT", "UPDATE", "DELETE", "DROP", "ALTER", "TRUNCATE",
    "MERGE", "GRANT", "REVOKE", "MSCK", "LOAD", "CREATE", "REPAIR", "SET", "USE"
  )

  /** 剥离注释与字符串字面量，避免 WHERE note='drop' 等被误杀 */
  private def stripNoise(sql: String): String = {
    val sb = new StringBuilder()
    var i = 0
    val n = sql.length
    while (i < n) {
      val c = sql.charAt(i)
      // -- 行注释
      if (c == '-' && i + 1 < n && sql.charAt(i + 1) == '-') {
        while (i < n && sql.charAt(i) != '\n') i += 1
      // /* */ 块注释
      } else if (c == '/' && i + 1 < n && sql.charAt(i + 1) == '*') {
        i += 2
        while (i + 1 < n && !(sql.charAt(i) == '*' && sql.charAt(i + 1) == '/')) i += 1
        i = math.min(n, i + 2)
        sb.append(' ')
      // '...' 字符串
      } else if (c == '\'' || c == '"') {
        val quote = c
        i += 1
        var inStr = true
        while (i < n && inStr) {
          if (sql.charAt(i) == quote) {
            if (i + 1 < n && sql.charAt(i + 1) == quote) i += 2
            else { i += 1; inStr = false }
          } else i += 1
        }
        sb.append("''")
      // `identifier`
      } else if (c == '`') {
        i += 1
        while (i < n && sql.charAt(i) != '`') { sb.append(sql.charAt(i)); i += 1 }
        i += 1
      } else {
        sb.append(c)
        i += 1
      }
    }
    sb.toString
  }

  /** SQL 安全校验 */
  private def validateSql(sql: String): Either[String, String] = {
    var clean = sql.trim
    while (clean.endsWith(";")) clean = clean.dropRight(1).trim
    if (clean.isEmpty) return Left("SQL 不能为空")

    val stripped = stripNoise(clean)
    val upperAll = stripped.toUpperCase.trim
    val head = upperAll.split("\\s+").headOption.getOrElse("")
    val allowed = Set("SELECT", "SHOW", "DESCRIBE", "DESC", "WITH", "EXPLAIN")
    if (!allowed.contains(head))
      return Left(s"只允许 SELECT / SHOW / DESCRIBE / WITH / EXPLAIN，检测到: $head")

    // SHOW / DESCRIBE 本身只读，放行（含 SHOW CREATE TABLE）
    if (head == "SHOW" || head == "DESCRIBE" || head == "DESC") {
      return Right(clean)
    }

    // SELECT / WITH / EXPLAIN：禁止混入 DDL/DML 关键字
    Forbidden.foreach { kw =>
      val rx = ("""(?s).*\b""" + kw + """\b.*""").r
      if (rx.matches(upperAll))
        return Left(s"禁止执行: $kw（仅允许查询语句）")
    }
    Right(clean)
  }

  /** 表列表 + 行数 */
  @GetMapping(Array("/tables"))
  def tables(): String = {
    try {
      val rows = hive.query("SHOW TABLES")
      val names = scala.collection.mutable.LinkedHashSet.empty[String]
      rows.foreach { r =>
        r.values.filter(v => v != null && v.nonEmpty && v != "amazon_reviews" && v != "false")
          .foreach(v => names += v)
      }
      val items = names.toList.sorted.map { n =>
        val cnt = try hive.countOf(s"SELECT COUNT(*) AS cnt FROM `$n`").getOrElse("-")
          catch { case _: Throwable => "-" }
        Map("table" -> n, "row_count" -> cnt)
      }
      ApiResponse.ok("[" + items.map(rowJson).mkString(",") + "]")
    } catch {
      case e: Throwable =>
        System.err.println("[hive/tables] " + e)
        ApiResponse.err(500, "SHOW TABLES failed: " + String.valueOf(e.getMessage))
    }
  }

  private def rowJson(m: Map[String, String]): String =
    "{" + m.toSeq.sortBy(_._1).map { case (k, v) => "\"" + k + "\":" + ApiResponse.str(v) }.mkString(",") + "}"

  /** 表结构 */
  @GetMapping(Array("/tables/{name}/schema"))
  def schema(@PathVariable name: String): String = {
    val safe = name.replaceAll("[^A-Za-z0-9_]", "")
    try {
      val rows = hive.query(s"DESCRIBE `$safe`")
      ApiResponse.ok("[" + rows.map(rowJson).mkString(",") + "]")
    } catch {
      case e: Throwable => ApiResponse.err(400, Option(e.getMessage).getOrElse("读取表结构失败").take(300))
    }
  }

  /** 执行 SQL（同步，限 1000 行） */
  @PostMapping(Array("/query"))
  def query(@RequestBody body: String): String = {
    val sql = parseSqlBody(body)
    validateSql(sql) match {
      case Left(err) =>
        queryHistory.addFirst(Map("sql" -> sql, "status" -> "REJECTED", "rows" -> "0",
          "ms" -> "0", "error" -> err, "time" -> java.time.Instant.now().toString))
        ApiResponse.err(400, err)
      case Right(clean) =>
        val started = System.currentTimeMillis()
        try {
          val finalSql = injectLimit(clean)
          val rows = hive.query(finalSql)
          val ms = System.currentTimeMillis() - started
          val cols = if (rows.nonEmpty) rows.head.keys.toSeq.sorted else Nil
          val data = rows.take(MaxRows)
          queryHistory.addFirst(Map("sql" -> clean, "status" -> "SUCCESS",
            "rows" -> data.size.toString, "ms" -> ms.toString,
            "error" -> "", "time" -> java.time.Instant.now().toString))
          while (queryHistory.size() > 50) queryHistory.pollLast()
          ApiResponse.ok(ApiResponse.obj(
            ("columns", "[" + cols.map(c => "\"" + c + "\"").mkString(",") + "]"),
            ("rows", "[" + data.map(rowJson).mkString(",") + "]"),
            ("row_count", data.size.toString),
            ("elapsed_ms", ms.toString)))
        } catch {
          case e: Throwable =>
            val ms = System.currentTimeMillis() - started
            val msg = Option(e.getMessage).getOrElse(e.getClass.getSimpleName).take(400)
            queryHistory.addFirst(Map("sql" -> clean, "status" -> "FAILED",
              "rows" -> "0", "ms" -> ms.toString,
              "error" -> msg, "time" -> java.time.Instant.now().toString))
            while (queryHistory.size() > 50) queryHistory.pollLast()
            ApiResponse.err(400, msg)
        }
    }
  }

  /** 解析 {"sql":"..."} 兼容裸 SQL */
  private def parseSqlBody(body: String): String = {
    val t = body.trim
    if (t.startsWith("{")) {
      try {
        val mapper = new com.fasterxml.jackson.databind.ObjectMapper()
        val node = mapper.readTree(t)
        if (node.hasNonNull("sql")) return node.get("sql").asText()
      } catch { case _: Throwable => () }
      val rx = "\"sql\"\\s*:\\s*\"((?:[^\"\\\\]|\\\\.)*)\"".r
      rx.findFirstMatchIn(t).map(_.group(1)
        .replace("\\n", "\n").replace("\\t", "\t").replace("\\\"", "\"")
        .replace("\\\\", "\\")).getOrElse(t)
    } else t
  }

  /** 强制 LIMIT：取**最外层**（最后一个）LIMIT；无则注入，过大则压到 1000 */
  private def injectLimit(clean: String): String = {
    val upper = clean.toUpperCase
    val head = upper.split("\\s+").headOption.getOrElse("")
    if (head == "SHOW" || head == "DESCRIBE" || head == "DESC") return clean
    if (head == "EXPLAIN") return clean // EXPLAIN 只返回计划，不取数
    val limRx = """(?i)\bLIMIT\s+(\d+)""".r
    val matches = limRx.findAllMatchIn(clean).toList
    matches.lastOption match {
      case Some(m) =>
        val n = m.group(1).toInt
        if (n <= MaxRows) clean
        else clean.substring(0, m.start) + s"LIMIT $MaxRows"
      case None =>
        if (head == "SELECT" || head == "WITH") s"$clean LIMIT $MaxRows"
        else s"SELECT * FROM ($clean) __hive_workbench_t LIMIT $MaxRows"
    }
  }

  /** 查询历史 */
  @GetMapping(Array("/history"))
  def history(): String = {
    import scala.jdk.CollectionConverters._
    val items = queryHistory.asScala.toList.take(20)
    ApiResponse.ok("[" + items.map(rowJson).mkString(",") + "]")
  }

  /** 图表推荐 */
  @PostMapping(Array("/chart/recommend"))
  def chartRecommend(@RequestBody body: String): String = {
    val colRx = "\"columns\"\\s*:\\s*\\[(.*?)\\]".r
    val cols = colRx.findFirstMatchIn(body).map(_.group(1))
      .map(_.split(",").map(_.trim.stripPrefix("\"").stripSuffix("\"")).toSeq).getOrElse(Nil)
    val hasDate = cols.exists { c =>
      val l = c.toLowerCase
      l.contains("date") || l.contains("time") || l.contains("month") || l.contains("year")
    }
    val numericish = cols.count { c =>
      val l = c.toLowerCase
      l.contains("count") || l.contains("score") || l.contains("ratio") || l.contains("avg") ||
        l.contains("sum") || l.contains("mae") || l.contains("rating") || l.contains("value") ||
        l.contains("pct") || l.contains("total") || l.contains("cnt")
    }
    val recommend =
      if (hasDate && numericish >= 1) "line"
      else if (cols.size == 2 && numericish == 1) "bar"
      else if (cols.size >= 3 && numericish >= 2) "bar"
      else if (cols.size == 2) "pie"
      else "table"
    ApiResponse.ok(ApiResponse.obj(("recommend", ApiResponse.str(recommend))))
  }

  private val savedCharts = new ConcurrentHashMap[String, String]()
  @PostMapping(Array("/chart/save"))
  def chartSave(@RequestBody body: String): String = {
    val id = System.currentTimeMillis().toString
    savedCharts.put(id, body)
    ApiResponse.ok(ApiResponse.obj(("id", ApiResponse.str(id))))
  }
}
