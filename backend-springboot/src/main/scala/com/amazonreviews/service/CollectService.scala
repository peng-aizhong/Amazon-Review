package com.amazonreviews.service

import java.net.URI
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths, StandardOpenOption}
import java.security.MessageDigest
import java.time.{Duration, Instant, LocalDate, ZoneOffset}

import com.amazonreviews.util.ReviewId
import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.spark.sql.types._
import org.apache.spark.sql.{Row, SaveMode, SparkSession}
import org.springframework.stereotype.Service

import scala.collection.mutable
import scala.util.Try

/**
 * 数据采集服务（Scala 版，对齐原 python-algorithms/data-collection/collect_electronics_500k.py）。
 *
 * 技术选型：JDK HttpClient 流式下载 + Jackson 流式解析 + Spark 写 Parquet/CSV。
 * 逻辑与 Python 版一致（确定性可复现）：
 *   第一遍：流式统计每个 parent_asin 的评论数
 *   选品：  评论数 ≤ 5000 的商品，按 SHA1(parent_asin) 稳定排序，累加至 50 万条
 *   第二遍：提取入选评论（typed Parquet）+ 内存聚合用户/商品/日特征
 *   元数据：提取入选商品元数据（含 features/description）
 *   导出：  user_features / product_features / daily_product_features / user_product_edges CSV
 *
 * 数据源：McAuley-Lab/Amazon-Reviews-2023 Electronics。
 * 默认走 hf-mirror.com（huggingface.co 直连在本环境不可达）。
 */
@Service
class CollectService(spark: SparkSession) {

  // 优先镜像，失败再试官方源
  private val MirrorBase =
    "https://hf-mirror.com/datasets/McAuley-Lab/Amazon-Reviews-2023/resolve/main/"
  private val OfficialBase =
    "https://huggingface.co/datasets/McAuley-Lab/Amazon-Reviews-2023/resolve/main/"
  private val ReviewPath = "raw/review_categories/Electronics.jsonl"
  private val MetaPath = "raw/meta_categories/meta_Electronics.jsonl"

  private val TargetReviews = 500_000
  private val MaxReviewsPerProduct = 5_000
  private val BatchSize = 5_000

  private val DataDir = Paths.get("D:\\AmazonReviews\\data\\collect")
  private val RawDir = DataDir.resolve("raw")
  private val ProcessedDir = DataDir.resolve("processed")

  private val mapper = new ObjectMapper()

  @volatile private var status = "idle"
  @volatile private var progress = ""
  def collectStatus: Map[String, String] = Map("status" -> status, "progress" -> progress)

  private def log(msg: String): Unit = {
    println(s"[collect] $msg")
    progress = msg
  }

  private def sha1Hex(s: String): String =
    MessageDigest.getInstance("SHA-1")
      .digest(s.getBytes(StandardCharsets.UTF_8))
      .map("%02x".format(_)).mkString

  /** Amazon timestamp（毫秒）→ UTC 日期字符串；非法返回 null（与 Python review_date 对齐） */
  private def reviewDate(ts: Long): String =
    if (ts <= 0) null
    else Try(LocalDate.ofInstant(Instant.ofEpochMilli(ts), ZoneOffset.UTC).toString).getOrElse(null)

  // ---------- typed schemas（与 Python pyarrow schema 字段类型一致） ----------
  // review_id：采集阶段生成并持久化，下游实验统一使用（不再各自生成）
  private val ReviewSchema = StructType(Seq(
    StructField("review_id", StringType),
    StructField("rating", DoubleType), StructField("title", StringType),
    StructField("text", StringType), StructField("asin", StringType),
    StructField("parent_asin", StringType), StructField("user_id", StringType),
    StructField("timestamp", LongType), StructField("review_date", StringType),
    StructField("helpful_vote", LongType), StructField("verified_purchase", BooleanType)))

  private val TextSchema = StructType(Seq(
    StructField("review_id", StringType),
    StructField("parent_asin", StringType), StructField("user_id", StringType),
    StructField("timestamp", LongType), StructField("text_length", IntegerType),
    StructField("title_length", IntegerType), StructField("exclamation_count", IntegerType),
    StructField("question_count", IntegerType), StructField("uppercase_ratio", DoubleType),
    StructField("text_sha1", StringType)))

  private val EdgeSchema = StructType(Seq(
    StructField("user_id", StringType), StructField("parent_asin", StringType),
    StructField("asin", StringType), StructField("timestamp", LongType),
    StructField("rating", DoubleType), StructField("verified_purchase", BooleanType),
    StructField("helpful_vote", LongType)))

  private val MetaSchema = StructType(Seq(
    StructField("parent_asin", StringType), StructField("main_category", StringType),
    StructField("title", StringType), StructField("average_rating", DoubleType),
    StructField("rating_number", LongType), StructField("features", StringType),
    StructField("description", StringType), StructField("price", StringType),
    StructField("store", StringType), StructField("categories", StringType),
    StructField("details", StringType)))

  // ---------- 流式下载（镜像优先；仅网络/HTTP 错误切换源，业务错误不重扫） ----------
  private def streamJsonl(path: String, label: String)(onLine: JsonNode => Unit): Unit = {
    val urls = Seq(MirrorBase + path, OfficialBase + path)
    var lastErr: Exception = null
    urls.foreach { url =>
      var reader: java.io.BufferedReader = null
      try {
        val client = HttpClient.newBuilder()
          .connectTimeout(Duration.ofSeconds(30))
          .followRedirects(HttpClient.Redirect.NORMAL)
          .build()
        val req = HttpRequest.newBuilder(URI.create(url)).GET().build()
        log(s"开始流式下载 $label（$url）...")
        val resp = client.send(req, HttpResponse.BodyHandlers.ofInputStream())
        if (resp.statusCode() != 200)
          throw new java.io.IOException(s"HTTP ${resp.statusCode()} for $url")
        reader = new java.io.BufferedReader(
          new java.io.InputStreamReader(resp.body(), StandardCharsets.UTF_8), 1 << 20)
      } catch {
        case e: Exception =>
          lastErr = e
          log(s"$label 下载失败（$url）: ${e.getMessage}，尝试下一个源...")
          reader = null
      }
      if (reader != null) {
        val counter = new java.util.concurrent.atomic.AtomicLong(0)
        try {
          var line = reader.readLine()
          while (line != null) {
            if (line.nonEmpty) {
              // 业务解析/回调错误直接抛出，不再换源从头重扫
              onLine(mapper.readTree(line))
              val n = counter.incrementAndGet()
              if (n % 500_000 == 0) log(s"$label 已处理 $n 行")
            }
            line = reader.readLine()
          }
        } finally reader.close()
        log(s"$label 扫描完成，共 ${counter.get()} 行")
        return
      }
    }
    throw new RuntimeException(s"$label 所有数据源均失败", lastErr)
  }

  private def textOf(node: JsonNode, field: String): String = {
    val v = node.path(field)
    if (v.isMissingNode || v.isNull) null
    else if (v.isTextual) v.asText()
    else v.toString
  }

  // ---------- 聚合计数器（对齐 Python SQLite user_agg/product_agg/daily_agg） ----------
  private class Agg {
    var count = 0
    var ratingSum = 0.0
    var ratingSqSum = 0.0
    var lowRating = 0
    var highRating = 0
    var verifiedCount = 0
    var verifiedKnown = 0
    var firstTs = Long.MaxValue
    var lastTs = Long.MinValue
    def add(rating: Double, ts: Long, verified: Boolean): Unit = {
      count += 1
      ratingSum += rating
      ratingSqSum += rating * rating
      if (rating <= 2) lowRating += 1
      if (rating >= 4) highRating += 1
      if (verified) verifiedCount += 1
      verifiedKnown += 1
      if (ts > 0) { if (ts < firstTs) firstTs = ts; if (ts > lastTs) lastTs = ts }
    }
    def avg: Double = if (count == 0) 0.0 else ratingSum / count
    def variance: Double =
      if (count == 0) 0.0
      else math.max(0.0, ratingSqSum / count - avg * avg)
  }

  /** 执行完整采集（由 DataController /api/collect/start 触发） */
  private val running = new java.util.concurrent.atomic.AtomicBoolean(false)

  def runCollection(): String = {
    // 原子占坑：第二个请求立刻返回，不会排队阻塞
    if (!running.compareAndSet(false, true)) return "already running"
    status = "running"
    try {
      Files.createDirectories(RawDir)
      Files.createDirectories(ProcessedDir)

      // 与 Python check_existing_outputs 一致：产出齐全则跳过
      val required = Seq(
        RawDir.resolve("electronics_reviews_selected.jsonl"),
        RawDir.resolve("electronics_metadata_selected.jsonl"),
        ProcessedDir.resolve("reviews_clean.parquet"),
        ProcessedDir.resolve("review_text_features.parquet"),
        ProcessedDir.resolve("user_product_edges.parquet"),
        ProcessedDir.resolve("product_metadata.parquet"),
        ProcessedDir.resolve("sampling_manifest.json"))
      if (required.forall(Files.exists(_))) {
        status = "skipped"
        log("产出文件已存在，跳过采集（如需重采请先删除 data/collect/processed）")
        return "skipped: outputs already exist"
      }

      // 清理上一轮全部输出（含 product_metadata），避免 Append 重复写入
      Seq("reviews_clean.parquet", "review_text_features.parquet",
          "user_product_edges.parquet", "product_metadata.parquet", "sampling_manifest.json")
        .foreach { n =>
          val p = ProcessedDir.resolve(n)
          if (Files.exists(p)) {
            log(s"清理残留输出 $n")
            deleteRecursively(p)
          }
        }

      // ---------- 第一遍：统计每个商品的评论数 ----------
      val counts = mutable.Map.empty[String, Int]
      streamJsonl(ReviewPath, "评论数据第一遍") { node =>
        val parent = node.path("parent_asin").asText("")
        if (parent.nonEmpty) counts(parent) = counts.getOrElse(parent, 0) + 1
      }

      // ---------- 选品：SHA1 稳定排序 + 累加预算（与 Python 完全一致） ----------
      log("按 SHA1 稳定排序选品 ...")
      val chosen = mutable.ArrayBuffer.empty[String]
      var total = 0
      counts.toSeq
        .filter(_._2 <= MaxReviewsPerProduct)
        .sortBy { case (asin, _) => sha1Hex(asin) }
        .foreach { case (asin, cnt) =>
          if (total + cnt <= TargetReviews) {
            chosen += asin
            total += cnt
          }
        }
      if (chosen.isEmpty) throw new RuntimeException("没有选出商品")
      log(s"入选商品 ${chosen.size} 个，预计评论 $total 条")
      val selected = chosen.toSet

      // ---------- 第二遍：提取入选评论 + 文本特征 + 边 + 内存聚合 ----------
      val rawPath = RawDir.resolve("electronics_reviews_selected.jsonl")
      val rawOut = Files.newBufferedWriter(rawPath, StandardCharsets.UTF_8,
        StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING)

      val reviewRows = mutable.ArrayBuffer.empty[Row]
      val textRows = mutable.ArrayBuffer.empty[Row]
      val edgeRows = mutable.ArrayBuffer.empty[Row]
      val userAgg = mutable.Map.empty[String, Agg]
      val productAgg = mutable.Map.empty[String, Agg]
      val dailyAgg = mutable.Map.empty[(String, String), Agg]
      val userProduct = mutable.Map.empty[(String, String), Int]
      var actualReviews = 0

      // 稳定 review_id（全局唯一规则，见 util.ReviewId）：
      //   sha256(user_id||parent_asin||timestamp||title||text)，相同内容第 2 条起追加 _2/_3
      // 持久化到 reviews_clean / review_text_features，所有下游模块统一读取。
      val idSeen = mutable.Map.empty[String, Int]
      def makeReviewId(userId: String, parent: String, ts: Long, title: String, text: String): String = {
        val base = ReviewId.base(userId, parent, ts.toString, title, text)
        val n = idSeen.getOrElseUpdate(base, 0) + 1
        idSeen(base) = n
        ReviewId.withSeq(base, n)
      }

      def flush(): Unit = {
        appendParquet(reviewRows, ProcessedDir.resolve("reviews_clean.parquet"), ReviewSchema)
        appendParquet(textRows, ProcessedDir.resolve("review_text_features.parquet"), TextSchema)
        appendParquet(edgeRows, ProcessedDir.resolve("user_product_edges.parquet"), EdgeSchema)
        reviewRows.clear(); textRows.clear(); edgeRows.clear()
      }

      streamJsonl(ReviewPath, "评论数据第二遍") { node =>
        val parent = node.path("parent_asin").asText("")
        if (selected.contains(parent)) {
          val text = node.path("text").asText("")
          val title = node.path("title").asText("")
          val asin = node.path("asin").asText("")
          val userId = node.path("user_id").asText("")
          val ts = node.path("timestamp").asLong(0)
          val rating = node.path("rating").asDouble(0.0)
          val helpful = node.path("helpful_vote").asLong(0)
          val verified = node.path("verified_purchase").asBoolean(false)
          val date = reviewDate(ts)

          rawOut.write(mapper.writeValueAsString(node))
          rawOut.write("\n")

          val textSha1 = sha1Hex(text)
          val rid = makeReviewId(userId, parent, ts, title, text)

          reviewRows += Row(rid, rating, title, text, asin, parent, userId, ts, date, helpful, verified)
          textRows += {
            val letters = text.count(_.isLetter)
            val upperRatio = if (letters == 0) 0.0 else text.count(_.isUpper).toDouble / letters
            Row(rid, parent, userId, ts, text.length, title.length,
              text.count(_ == '!'), text.count(_ == '?'), upperRatio, textSha1)
          }
          edgeRows += Row(userId, parent, asin, ts, rating, verified, helpful)

          // 特征聚合（对齐 Python user_agg / product_agg / daily_agg / user_product）
          if (userId.nonEmpty) userAgg.getOrElseUpdate(userId, new Agg).add(rating, ts, verified)
          productAgg.getOrElseUpdate(parent, new Agg).add(rating, ts, verified)
          if (date != null) dailyAgg.getOrElseUpdate((parent, date), new Agg).add(rating, ts, verified)
          if (userId.nonEmpty) {
            val key = (userId, parent)
            userProduct(key) = userProduct.getOrElse(key, 0) + 1
          }

          actualReviews += 1
          if (reviewRows.size >= BatchSize) flush()
        }
      }
      flush()
      rawOut.close()

      // ---------- 元数据：入选商品（含 features/description，与 Python 对齐） ----------
      val metaRows = mutable.ArrayBuffer.empty[Row]
      val metaRawPath = RawDir.resolve("electronics_metadata_selected.jsonl")
      val metaOut = Files.newBufferedWriter(metaRawPath, StandardCharsets.UTF_8,
        StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING)
      var metaMatched = 0
      streamJsonl(MetaPath, "商品元数据") { node =>
        val parent = node.path("parent_asin").asText("")
        if (selected.contains(parent)) {
          metaOut.write(mapper.writeValueAsString(node))
          metaOut.write("\n")
          metaRows += Row(
            parent,
            textOf(node, "main_category"),
            textOf(node, "title"),
            node.path("average_rating").asDouble(0.0),
            node.path("rating_number").asLong(0),
            textOf(node, "features"),
            textOf(node, "description"),
            textOf(node, "price"),
            textOf(node, "store"),
            Option(node.path("categories")).filterNot(_.isNull).map(_.toString).orNull,
            Option(node.path("details")).filterNot(_.isNull).map(_.toString).orNull)
          metaMatched += 1
          if (metaRows.size >= 2000) {
            appendParquet(metaRows, ProcessedDir.resolve("product_metadata.parquet"), MetaSchema)
            metaRows.clear()
          }
        }
      }
      appendParquet(metaRows, ProcessedDir.resolve("product_metadata.parquet"), MetaSchema)
      metaOut.close()

      // ---------- 导出特征 CSV（与 Python export_feature_tables 对齐） ----------
      log("导出用户、商品、每日趋势和关系特征表 ...")
      writeCsv(ProcessedDir.resolve("user_features.csv"),
        Seq("user_id", "review_count", "avg_rating", "rating_variance",
          "low_rating_count", "high_rating_count", "first_timestamp", "last_timestamp"),
        userAgg.toSeq.sortBy { case (_, a) => -a.count }.map { case (uid, a) =>
          Seq(uid, a.count, round4(a.avg), round4(a.variance), a.lowRating, a.highRating,
            tsOrNull(a.firstTs), tsOrNull(a.lastTs))
        })

      writeCsv(ProcessedDir.resolve("product_features.csv"),
        Seq("parent_asin", "review_count", "avg_rating", "rating_variance",
          "low_rating_count", "low_rating_ratio", "high_rating_count", "high_rating_ratio",
          "verified_count", "verified_purchase_ratio", "first_timestamp", "last_timestamp"),
        productAgg.toSeq.sortBy { case (_, a) => -a.count }.map { case (pid, a) =>
          val vRatio =
            if (a.verifiedKnown > 0) round4(a.verifiedCount.toDouble / a.verifiedKnown) else null
          Seq(pid, a.count, round4(a.avg), round4(a.variance),
            a.lowRating, round4(a.lowRating.toDouble / a.count),
            a.highRating, round4(a.highRating.toDouble / a.count),
            a.verifiedCount, vRatio, tsOrNull(a.firstTs), tsOrNull(a.lastTs))
        })

      writeCsv(ProcessedDir.resolve("daily_product_features.csv"),
        Seq("parent_asin", "review_date", "review_count", "avg_rating",
          "low_rating_count", "low_rating_ratio", "high_rating_count", "high_rating_ratio"),
        dailyAgg.toSeq.sortBy { case ((pid, d), _) => (pid, d) }.map { case ((pid, d), a) =>
          Seq(pid, d, a.count, round4(a.avg),
            a.lowRating, round4(a.lowRating.toDouble / a.count),
            a.highRating, round4(a.highRating.toDouble / a.count))
        })

      writeCsv(ProcessedDir.resolve("user_product_edges.csv"),
        Seq("user_id", "parent_asin", "review_count"),
        userProduct.toSeq.sortBy { case ((u, p), _) => (u, p) }.map { case ((u, p), n) =>
          Seq(u, p, n)
        })

      // ---------- 采样清单 ----------
      val manifest =
        s"""{
           |  "dataset": "Amazon Reviews 2023 - Electronics",
           |  "sampling_method": "Select complete parent_asin product review groups using deterministic SHA1 ordering",
           |  "target_reviews": $TargetReviews,
           |  "max_reviews_per_product": $MaxReviewsPerProduct,
           |  "actual_reviews": $actualReviews,
           |  "selected_products": ${chosen.size},
           |  "users_in_selected_product_scope": ${userAgg.size},
           |  "products_with_reviews": ${productAgg.size},
           |  "daily_product_rows": ${dailyAgg.size},
           |  "unique_user_product_edges": ${userProduct.size},
           |  "metadata_matched": $metaMatched,
           |  "metadata_missing": ${chosen.size - metaMatched},
           |  "limitations": [
           |    "No ground-truth fake-review labels are supplied.",
           |    "No ground-truth product defect/failure labels are supplied.",
           |    "User features describe only reviews on selected products, not complete Amazon-wide user histories.",
           |    "Whole-product sampling may produce an actual review count below the target.",
           |    "Daily trends describe selected products only."
           |  ],
           |  "created_at": "${Instant.now()}"
           |}""".stripMargin
      Files.write(ProcessedDir.resolve("sampling_manifest.json"),
        manifest.getBytes(StandardCharsets.UTF_8))

      status = "done"
      log(s"采集完成：${chosen.size} 个商品 / $actualReviews 条评论 / ${userAgg.size} 用户")
      s"done: ${chosen.size} products, $actualReviews reviews"
    } catch {
      case e: Exception =>
        status = "failed"
        // 失败清理半成品，下次可干净重试
        Seq("reviews_clean.parquet", "review_text_features.parquet", "user_product_edges.parquet")
          .foreach { n =>
            val p = ProcessedDir.resolve(n)
            if (Files.exists(p)) deleteRecursively(p)
          }
        log(s"采集失败: ${e.getMessage}")
        s"failed: ${e.getMessage}"
    } finally {
      running.set(false)
    }
  }

  private def deleteRecursively(p: java.nio.file.Path): Unit = {
    try {
      if (Files.isDirectory(p)) {
        Files.list(p).forEach(deleteRecursively)
      }
      Files.deleteIfExists(p)
    } catch { case _: Exception => () }
  }

  private def round4(d: Double): java.lang.Double =
    if (d.isNaN || d.isInfinite) null else BigDecimal(d).setScale(4, BigDecimal.RoundingMode.HALF_UP).toDouble

  private def tsOrNull(t: Long): java.lang.Long =
    if (t == Long.MaxValue || t == Long.MinValue) null else t

  /** typed Parquet 追加写（schema 与 Python pyarrow 完全一致） */
  private def appendParquet(rows: mutable.ArrayBuffer[Row], target: Path, schema: StructType): Unit = {
    if (rows.isEmpty) return
    val df = spark.createDataFrame(spark.sparkContext.parallelize(rows.toSeq), schema)
    df.coalesce(1).write.mode(SaveMode.Append)
      .parquet("file:///" + target.toString.replace("\\", "/"))
  }

  private def writeCsv(target: Path, headers: Seq[String], rows: Seq[Seq[Any]]): Unit = {
    val sb = new StringBuilder
    sb.append(headers.mkString(",")).append("\n")
    rows.foreach { r =>
      sb.append(r.map {
        case null => ""
        case v: java.lang.Double => String.valueOf(v)
        case v => String.valueOf(v)
      }.mkString(",")).append("\n")
    }
    Files.write(target, sb.toString.getBytes(StandardCharsets.UTF_8))
  }
}
