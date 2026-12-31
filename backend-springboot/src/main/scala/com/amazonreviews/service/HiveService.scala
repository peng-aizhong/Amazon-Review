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
      // 不在此处统一加 LIMIT：业务 SQL 自带正确行数语义
      // 工作台无限制查询由 HiveController.injectLimit 负责封顶
      val rows = spark.sql(sql).collect()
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

  /** 商品证据（评论数、平均评分）缓存：用于搜索排序与快捷商品展示 */
  @volatile private var evidenceCache: Map[String, (Int, Double)] = null

  def productEvidence: Map[String, (Int, Double)] = {
    if (evidenceCache == null) synchronized {
      if (evidenceCache == null) {
        evidenceCache = try {
          query("SELECT parent_asin, review_count, avg_rating FROM product_statistics")
            .flatMap { r =>
              val a = Option(r.getOrElse("parent_asin", "")).map(_.trim).filter(_.nonEmpty)
              val cnt = scala.util.Try(r.getOrElse("review_count", "0").toDouble).toOption.map(_.toInt)
              val avg = scala.util.Try(r.getOrElse("avg_rating", "0").toDouble).toOption.getOrElse(0.0)
              for (asin <- a; c <- cnt) yield asin -> (c, avg)
            }.toMap
        } catch {
          case e: Exception =>
            println(s"[evidence] load fail: ${e.getMessage}")
            Map.empty[String, (Int, Double)]
        }
        println(s"[evidence] loaded ${evidenceCache.size} product evidence rows")
      }
    }
    evidenceCache
  }

  /** 中文检索词到英文标题词的映射（按最长词优先匹配） */
  private val searchAliases: Seq[(String, Seq[Seq[String]])] = Seq(
    "蓝牙耳机" -> Seq(Seq("bluetooth"), Seq("headphone", "headset", "earbud", "earphone")),
    "无线耳机" -> Seq(Seq("wireless"), Seq("headphone", "headset", "earbud", "earphone")),
    "游戏耳机" -> Seq(Seq("gaming"), Seq("headphone", "headset", "earbud", "earphone")),
    "耳机" -> Seq(Seq("headphone", "headset", "earbud", "earphone")),
    "蓝牙" -> Seq(Seq("bluetooth")),
    "音箱" -> Seq(Seq("speaker", "soundbar")),
    "音响" -> Seq(Seq("speaker", "audio")),
    "收音机" -> Seq(Seq("radio")),
    "充电器" -> Seq(Seq("charger", "charging")),
    "充电线" -> Seq(Seq("cable", "charger")),
    "数据线" -> Seq(Seq("cable", "cord")),
    "摄像头" -> Seq(Seq("camera")),
    "相机" -> Seq(Seq("camera")),
    "键盘" -> Seq(Seq("keyboard")),
    "鼠标" -> Seq(Seq("mouse")),
    "手表" -> Seq(Seq("watch")),
    "显示器" -> Seq(Seq("monitor")),
    "硬盘" -> Seq(Seq("drive", "ssd", "hdd")),
    "存储卡" -> Seq(Seq("memory card", "microsd", "sd card"))
  )

  private def searchGroups(key: String): Seq[Seq[String]] = {
    val kl = key.toLowerCase
    searchAliases.find { case (cn, _) => kl == cn }
      .map(_._2)
      .orElse(searchAliases.filter { case (cn, _) => kl.contains(cn) }.sortBy(-_._1.length).headOption.map(_._2))
      .getOrElse(kl.split("\\s+").toSeq.map(_.trim).filter(_.nonEmpty).map(t => Seq(t)))
  }

  /** 商品关键字搜索：优先返回证据充足（评论数多）的商品，避免低证据商品排在最前 */
  def searchProducts(q: String, limit: Int): List[Map[String, String]] = {
    val key = Option(q).getOrElse("").trim
    if (key.isEmpty) return Nil
    val m = productTitles
    val kl = key.toLowerCase
    val ev = productEvidence
    def one(a: String, t: String): Map[String, String] = {
      val (cnt, avg) = ev.getOrElse(a, (0, 0.0))
      Map(
        "parent_asin" -> a,
        "product_title" -> t,
        "review_count" -> cnt.toString,
        "avg_rating" -> f"$avg%.2f"
      )
    }
    if (m.contains(key)) List(one(key, m(key)))
    else {
      val groups = searchGroups(kl)
      if (groups.isEmpty) Nil
      else {
        m.toSeq
          .filter { case (_, t) =>
            val tl = Option(t).getOrElse("").toLowerCase
            groups.forall(g => g.exists(term => tl.contains(term)))
          }
          .sortBy { case (a, t) =>
            val cnt = ev.get(a).map(_._1).getOrElse(0)
            (-cnt, if (t.toLowerCase.startsWith(kl)) 0 else 1, t.length)
          }
          .take(limit)
          .map { case (a, t) => one(a, t) }
          .toList
      }
    }
  }

  /** 快捷检索商品：评论数充足的热门商品 + 耳机/音频类商品 */
  def featuredProducts(limit: Int): List[Map[String, String]] = {
    val perGroup = Math.max(2, Math.min(6, limit / 2))
    val baseSql = """SELECT s.parent_asin,
      |  COALESCE(p.title, s.parent_asin) product_title,
      |  CAST(s.review_count AS INT) review_count,
      |  s.avg_rating
      |FROM product_statistics s LEFT JOIN products p ON s.parent_asin = p.parent_asin
      |WHERE CAST(s.review_count AS INT) >= 100""".stripMargin
    val top = try {
      query(baseSql + s" ORDER BY CAST(s.review_count AS INT) DESC LIMIT $perGroup")
        .map(_ + ("group" -> "热门"))
    } catch { case e: Exception => println(s"[featured] top fail: ${e.getMessage}"); Nil }
    val phones = try {
      query(baseSql + " AND lower(COALESCE(p.title,'')) RLIKE 'headphone|earbud|earphone|headset' " +
        s"ORDER BY CAST(s.review_count AS INT) DESC LIMIT $perGroup")
        .map(_ + ("group" -> "耳机"))
    } catch { case e: Exception => println(s"[featured] phones fail: ${e.getMessage}"); Nil }
    val seen = scala.collection.mutable.LinkedHashSet.empty[String]
    (top ++ phones).filter { m =>
      val a = m.getOrElse("parent_asin", "")
      a.nonEmpty && seen.add(a)
    }.take(Math.max(4, Math.min(10, limit)))
  }
}
