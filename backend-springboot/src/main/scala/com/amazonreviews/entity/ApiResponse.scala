package com.amazonreviews.entity

/**
 * 统一 API 响应（由原 backend/JsonUtil 迁入，零第三方依赖）。
 */
object ApiResponse {

  def esc(s: String): String = {
    if (s == null) return "null"
    val sb = new StringBuilder("\"")
    s.foreach {
      case '"'  => sb.append("\\\"")
      case '\\' => sb.append("\\\\")
      case '\n' => sb.append("\\n")
      case '\r' => sb.append("\\r")
      case '\t' => sb.append("\\t")
      case c if c < 0x20 => sb.append(f"\\u${c.toInt}%04x")
      case c => sb.append(c)
    }
    sb.append("\"")
    sb.toString
  }

  def str(s: String): String = if (s == null) "null" else esc(s)

  def row(m: Map[String, String]): String =
    m.map { case (k, v) => s"${esc(k)}:${str(v)}" }.mkString("{", ",", "}")

  def arr(rows: Seq[Map[String, String]]): String =
    rows.map(row).mkString("[", ",", "]")

  def obj(fields: (String, String)*): String =
    fields.map { case (k, v) => s"${esc(k)}:$v" }.mkString("{", ",", "}")

  def ok(data: String, extra: (String, String)*): String = {
    val base = obj(("code", "0"), ("message", "\"ok\""), ("data", data))
    if (extra.isEmpty) base
    else base.dropRight(1) + "," +
      extra.map { case (k, v) => s"${esc(k)}:$v" }.mkString(",") + "}"
  }

  def err(code: Int, message: String): String =
    obj(("code", code.toString), ("message", str(message)), ("data", "null"))
}
