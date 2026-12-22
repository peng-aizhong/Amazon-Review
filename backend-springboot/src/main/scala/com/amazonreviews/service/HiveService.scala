package com.amazonreviews.service

import org.apache.spark.sql.SparkSession
import org.springframework.stereotype.Service

/**
 * Hive 查询服务（分析结果表读取 + 商品名称查询）。
 */
@Service
class HiveService(spark: SparkSession) {

  def query(sql: String): List[Map[String, String]] = {
    try {
      // 防止无 LIMIT 的查询把全表 collect 到 Driver
      val trimmed = sql.trim.stripSuffix(";").trim
      val upper = trimmed.toUpperCase
      val capped =
        if (upper.startsWith("SELECT") && !upper.contains(" LIMIT "))
          s"$trimmed LIMIT 5000"
        else trimmed
      val rows = spark.sql(capped).collect()
      if (rows.isEmpty) Nil
      else {
        val fields = rows.head.schema.fieldNames
        rows.toList.map { r =>
          fields.zipWithIndex.map { case (name, i) =>
            name -> (if (r.isNullAt(i)) null else r.get(i).toString)
          }.toMap
        }
      }
    } catch {
      case e: Throwable =>
        // JDK21 下 Hive SerDe 可能抛 Error，统一转成可读信息
        val msg = Option(e.getMessage).getOrElse(e.getClass.getName)
        System.err.println(s"[hive] query failed: $msg")
        e.printStackTrace()
        throw new RuntimeException(msg, e)
    }
  }

  def countOf(sql: String): Option[String] =
    try {
      query(sql).headOption.flatMap { r =>
        r.values.find(v => v != null && v.nonEmpty)
      }
    } catch { case e: Throwable => println(s"[hive] fail: ${e.getMessage}"); None }

  /** 商品名称缓存（parent_asin → title） */
  @volatile private var titleCache: Map[String, String] = null

  def productTitles: Map[String, String] = {
    if (titleCache == null) synchronized {
      if (titleCache == null) {
        titleCache = try {
          query("SELECT parent_asin, title FROM products")
            .flatMap(r => Option(r("parent_asin")).map(_ -> Option(r("title")).getOrElse("")))
            .toMap
        } catch { case e: Exception => println(s"[title] load fail: ${e.getMessage}"); Map.empty[String, String] }
        println(s"[title] loaded ${titleCache.size} product titles")
      }
    }
    titleCache
  }

  def titleOf(asin: String): String =
    if (asin == null) "" else productTitles.getOrElse(asin, asin)

  /** 商品关键字搜索（名称模糊匹配） */
  def searchProducts(q: String, limit: Int): List[Map[String, String]] = {
    val key = Option(q).getOrElse("").trim
    if (key.isEmpty) return Nil
    val m = productTitles
    val kl = key.toLowerCase
    if (m.contains(key)) List(Map("parent_asin" -> key, "product_title" -> m(key)))
    else {
      m.toSeq
        .filter { case (_, t) => t != null && t.toLowerCase.contains(kl) }
        .sortBy { case (_, t) => (if (t.toLowerCase.startsWith(kl)) 0 else 1, t.length) }
        .take(limit)
        .map { case (a, t) => Map("parent_asin" -> a, "product_title" -> t) }
        .toList
    }
  }
}
