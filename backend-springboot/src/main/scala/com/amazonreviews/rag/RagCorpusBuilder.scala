package com.amazonreviews.rag

import java.nio.file.{Files, Path, Paths}

import org.apache.lucene.analysis.standard.StandardAnalyzer
import org.apache.lucene.document._
import org.apache.lucene.index.{DirectoryReader, IndexWriter, IndexWriterConfig, Term, VectorSimilarityFunction}
import org.apache.lucene.store.FSDirectory
import org.apache.spark.sql.{Row, SparkSession}
import org.apache.spark.sql.functions._

import com.amazonreviews.spark.{JobUtils, LocalSpark}
import com.amazonreviews.util.ReviewId
import scala.jdk.CollectionConverters._

/**
 * RAG 语料构建：把商品/评论/分析结果整理为知识文档并写入 Lucene 索引
 * （BM25 倒排 + HNSW 向量，等价方案替代 Qdrant，同进程零外部依赖）。
 *
 * 三个索引目录（D:\AmazonReviews\data\rag_index\）：
 *   products/  —— 商品知识文档（商品知识向量）
 *   reviews/   —— 评论知识文档（评论知识向量，50 万级）
 *   analysis/  —— 分析结果文档（风险/异常/趋势报告）
 *
 * 评论文档单元=一条评论；review_id 与 Spark 实验共用同一持久化列
 * （reviews_clean.review_id = sha256(user_id||parent_asin||timestamp||title||text)，
 *   见 util.ReviewId），因此 RAG 证据可回查异常检测/近重复/风险分析结果。
 * 每批落盘并 commit，服务端可在构建中途增量打开已有段检索。
 */
object RagCorpusBuilder {

  val IndexRoot: Path = Paths.get(
    sys.env.getOrElse("RAG_INDEX_DIR", "D:\\AmazonReviews\\data\\rag_index"))

  def run(spark: SparkSession): String = {
    val t0 = System.currentTimeMillis()
    val embed = EmbeddingService.get()
    val parts = scala.collection.mutable.ArrayBuffer[String]()

    // DONE 标记：已完成的集合跳过重建（重启/重跑不浪费已建索引）
    if (isDone("products")) parts += "products=skip"
    else { parts += buildProducts(spark, embed); markDone("products") }
    if (isDone("analysis")) parts += "analysis=skip"
    else { parts += buildAnalysis(spark, embed); markDone("analysis") }
    if (isDone("reviews")) parts += "reviews=skip"
    else { parts += buildReviews(spark, embed); markDone("reviews") }

    // 元信息：记录向量实现，防止查询端用错向量空间
    val meta = s"""{"model":"${embed.modelName}","dim":${embed.dimension},"built_at":"${java.time.Instant.now()}"}"""
    Files.write(IndexRoot.resolve("meta.json"), meta.getBytes("UTF-8"))

    val secs = (System.currentTimeMillis() - t0) / 1000
    s"rag index built in ${secs}s: " + parts.mkString("; ")
  }

  private def isDone(name: String): Boolean =
    Files.exists(IndexRoot.resolve(name).resolve("DONE"))
  private def markDone(name: String): Unit =
    Files.write(IndexRoot.resolve(name).resolve("DONE"), Array.emptyByteArray)

  // ---------- 商品知识库 ----------
  private def buildProducts(spark: SparkSession, embed: EmbeddingService): String = {
    val rows = spark.sql(
      """SELECT parent_asin, title, main_category, average_rating, rating_number,
        |  features, description, price, store, categories
        |FROM products""".stripMargin).collect()

    val writer = newWriter("products")
    var done = 0
    var lastCommit = 0
    try {
      rows.grouped(256).foreach { batch =>
        val texts = batch.map(productText)
        val vecs = embed.embed(texts.map(_.take(800)))
        batch.zipWithIndex.foreach { case (r, i) =>
          val vec = vecs(i)
          val doc = new Document()
          val asin = str(r, "parent_asin")
          doc.add(new StringField("id", s"prod:$asin", Field.Store.YES))
          doc.add(new StringField("doc_type", "product", Field.Store.YES))
          doc.add(new StringField("asin", asin, Field.Store.YES))
          doc.add(new TextField("text", texts(i), Field.Store.YES))
          doc.add(new StoredField("title", str(r, "title")))
          doc.add(new StoredField("main_category", str(r, "main_category")))
          doc.add(new StoredField("avg_rating", str(r, "average_rating")))
          doc.add(new StoredField("rating_number", str(r, "rating_number")))
          doc.add(new StoredField("price", str(r, "price")))
          doc.add(new StoredField("store", str(r, "store")))
          doc.add(new KnnFloatVectorField("vec", vec, VectorSimilarityFunction.COSINE))
          writer.addDocument(doc)
          done += 1
        }
        if (done - lastCommit >= 2000) {
          writer.commit(); lastCommit = done
          System.err.println(s"[rag] products indexed: $done / ${rows.length}")
        }
      }
      writer.commit()
    } finally writer.close()
    s"products=${rows.length}"
  }

  private def productText(r: Row): String = {
    val feats = seqStr(r, "features").take(8).map(_.take(120))
    val descs = seqStr(r, "description").take(3).map(_.take(300))
    val cats = seqStr(r, "categories").take(3)
    val sb = new StringBuilder
    sb.append(s"商品编号：${str(r, "parent_asin")}\n")
    sb.append(s"商品名称：${str(r, "title")}\n")
    sb.append(s"商品类别：${str(r, "main_category")}${if (cats.nonEmpty) " / " + cats.mkString(" / ") else ""}\n")
    sb.append(s"商品平均评分：${str(r, "average_rating")}\n")
    sb.append(s"商品评分数量：${str(r, "rating_number")}\n")
    sb.append(s"商品价格：${str(r, "price")}\n")
    if (str(r, "store").nonEmpty) sb.append(s"品牌店铺：${str(r, "store")}\n")
    if (feats.nonEmpty) sb.append("商品主要特点：\n" + feats.zipWithIndex.map { case (f, i) => s"${i + 1}. $f" }.mkString("\n") + "\n")
    if (descs.nonEmpty) sb.append("商品描述：\n" + descs.mkString("\n"))
    sb.toString
  }

  // ---------- 评论知识库 ----------
  // 向量化策略：全部 50 万评论入 BM25 文本索引；仅"高价值证据"生成向量
  // （高赞 / 低分长评 / 长文），混合检索两路互补：BM25 全量覆盖 + 向量语义泛化。
  private def shouldVectorize(r: Row): Boolean = {
    val hv = scala.util.Try(str(r, "helpful_vote").toInt).getOrElse(0)
    val rating = scala.util.Try(str(r, "rating").toDouble).getOrElse(0.0)
    val len = str(r, "text").length
    hv >= 3 || (rating <= 2.0 && len >= 150) || len >= 400
  }

  private def buildReviews(spark: SparkSession, embed: EmbeddingService): String = {
    // review_id 统一入口：优先读取持久化列（采集/回填），缺失时按同一公式派生
    val df = JobUtils.ensureReviewId(spark.table("reviews"))
      .filter(col("text").isNotNull && length(col("text")) > 0)
      .select(col("review_id"), col("rating"), col("title"), col("text"),
        col("parent_asin"), col("user_id"), col("timestamp"), col("review_date"),
        col("helpful_vote"), col("verified_purchase"))
    val total = df.count()

    // 断点续建：读已有 id 集合，跳过已入索引的评论（内存 ~30MB/50 万条）
    val existing = new java.util.concurrent.ConcurrentHashMap[String, java.lang.Boolean]()
    try {
      if (DirectoryReader.indexExists(FSDirectory.open(IndexRoot.resolve("reviews")))) {
        val reader = DirectoryReader.open(FSDirectory.open(IndexRoot.resolve("reviews")))
        val it = reader.leaves().iterator()
        while (it.hasNext) {
          val ctx = it.next()
          val ids = ctx.reader().terms("id")
          if (ids != null) {
            val terms = ids.iterator()
            var t = terms.next()
            while (t != null) {
              existing.put(t.utf8ToString(), java.lang.Boolean.TRUE)
              t = terms.next()
            }
          }
        }
        reader.close()
      }
    } catch { case e: Throwable => System.err.println(s"[rag] resume scan fail: ${e.getMessage}") }
    if (!existing.isEmpty) System.err.println(s"[rag] reviews resume: ${existing.size} already indexed")

    val writer = newWriter("reviews", append = !existing.isEmpty)
    var done = 0
    var vecCount = 0
    var lastCommit = 0
    try {
      val buf = scala.collection.mutable.ArrayBuffer[Row]()
      def flush(): Unit = {
        if (buf.isEmpty) return
        val texts = buf.map(reviewText).toSeq
        val vecs = embed.embed(texts.map(_.take(500)))
        buf.zip(vecs).foreach { case (r, vec) =>
          writer.addDocument(reviewDoc(r, Some(vec)))
        }
        vecCount += buf.size
        done += buf.size
        buf.clear()
        // 每 5000 条 commit 一次：兼顾增量可检索与段数量
        if (done - lastCommit >= 5000) { writer.commit(); lastCommit = done }
        if (done % 20000 < 128) System.err.println(s"[rag] reviews vec-indexed: $done / $total")
      }
      df.toLocalIterator().asScala.foreach { r =>
        val rid = "rev:" + reviewId(r)
        if (!existing.containsKey(rid)) {
          val vec = shouldVectorize(r)
          if (vec) buf += r
          else { writer.addDocument(reviewDoc(r, None)); done += 1 }
          if (buf.size >= 256) flush()
          if (done - lastCommit >= 5000) { writer.commit(); lastCommit = done }
          if (done % 50000 < 1) System.err.println(s"[rag] reviews indexed: $done / $total (vec=$vecCount)")
        }
      }
      flush()
      writer.commit()
    } finally writer.close()
    // 向量化覆盖率统计：BM25 覆盖全部评论，语义向量仅覆盖高价值证据（README/报告如实披露）
    val metrics = s"""{"total":$total,"indexed":$done,"vectorized":$vecCount}"""
    try Files.write(IndexRoot.resolve("reviews").resolve("metrics.json"), metrics.getBytes("UTF-8"))
    catch { case _: Throwable => }
    s"reviews=$done/$total(vec=$vecCount)"
  }

  private def reviewDoc(r: Row, vec: Option[Array[Float]]): Document = {
    val doc = new Document()
    val rid = reviewId(r)
    doc.add(new StringField("id", s"rev:$rid", Field.Store.YES))
    doc.add(new StringField("doc_type", "review", Field.Store.YES))
    doc.add(new StringField("asin", str(r, "parent_asin"), Field.Store.YES))
    doc.add(new TextField("text", reviewText(r), Field.Store.YES))
    doc.add(new StoredField("title", str(r, "title")))
    doc.add(new StoredField("body", str(r, "text")))
    doc.add(new StoredField("user_id", str(r, "user_id")))
    doc.add(new StoredField("rating", str(r, "rating")))
    doc.add(new StoredField("review_date", str(r, "review_date")))
    doc.add(new StoredField("helpful_vote", str(r, "helpful_vote")))
    doc.add(new StoredField("verified_purchase", str(r, "verified_purchase")))
    doc.add(new IntPoint("rating_i",
      math.round(scala.util.Try(str(r, "rating").toDouble).getOrElse(0.0)).toInt))
    vec.foreach(v => doc.add(new KnnFloatVectorField("vec", v, VectorSimilarityFunction.COSINE)))
    doc
  }

  private def reviewText(r: Row): String = {
    val sb = new StringBuilder
    sb.append(s"商品编号：${str(r, "parent_asin")}\n")
    sb.append(s"评分：${str(r, "rating")}\n")
    sb.append(s"评论标题：${str(r, "title")}\n")
    sb.append(s"评论内容：${str(r, "text")}\n")
    sb.append(s"评论日期：${str(r, "review_date")}\n")
    sb.append(s"是否验证购买：${str(r, "verified_purchase")}\n")
    sb.append(s"有用票数：${str(r, "helpful_vote")}")
    sb.toString
  }

  private def reviewId(r: Row): String = {
    // 优先使用持久化 review_id（与 Spark 实验/分析结果同一 ID 空间）
    val persisted = str(r, "review_id")
    if (persisted.nonEmpty) persisted
    else ReviewId.base(str(r, "user_id"), str(r, "parent_asin"), str(r, "timestamp"),
      str(r, "title"), str(r, "text"))
  }

  // ---------- 分析结果知识库 ----------
  private def buildAnalysis(spark: SparkSession, embed: EmbeddingService): String = {
    val docs = scala.collection.mutable.ArrayBuffer[(String, String, String)]() // (id, asin, text)

    // 商品风险报告（存在 product_risk_results 时才建）
    try {
      val risk = spark.sql(
        """SELECT parent_asin, product_title, risk_level, product_risk_score,
          |  low_rating_ratio, anomaly_ratio, duplicate_ratio, user_risk_ratio,
          |  burst_score, risk_reason, review_count, avg_rating
          |FROM product_risk_results""".stripMargin).collect()
      risk.foreach { r =>
        val asin = str(r, "parent_asin")
        val text =
          s"""商品编号：$asin
             |商品名称：${str(r, "product_title")}
             |分析类型：商品质量风险评估
             |风险等级：${str(r, "risk_level")}
             |综合风险分：${str(r, "product_risk_score")}
             |低评分率：${str(r, "low_rating_ratio")}
             |异常评论比例：${str(r, "anomaly_ratio")}
             |重复评论比例：${str(r, "duplicate_ratio")}
             |风险用户比例：${str(r, "user_risk_ratio")}
             |评论突增分：${str(r, "burst_score")}
             |风险原因：${str(r, "risk_reason")}
             |评论数量：${str(r, "review_count")}
             |平均评分：${str(r, "avg_rating")}""".stripMargin
        docs += ((s"risk:$asin", asin, text))
      }
    } catch { case e: Throwable => System.err.println(s"[rag] risk results skip: ${e.getMessage}") }

    // 商品趋势预测摘要
    try {
      val trend = spark.sql(
        """SELECT parent_asin, target_month, actual_review_count,
          |  predicted_persistence, predicted_moving_average, predicted_linear, predicted_random_forest
          |FROM product_trend_predictions ORDER BY parent_asin, target_month""".stripMargin).collect()
      trend.foreach { r =>
        val asin = str(r, "parent_asin")
        val month = str(r, "target_month")
        val text =
          s"""商品编号：$asin
             |分析类型：评论趋势预测
             |预测月份：$month
             |实际评论数：${str(r, "actual_review_count")}
             |预测评论数（持续/移动平均/线性回归/随机森林）：${str(r, "predicted_persistence")} / ${str(r, "predicted_moving_average")} / ${str(r, "predicted_linear")} / ${str(r, "predicted_random_forest")}""".stripMargin
        docs += ((s"trend:$asin:$month", asin, text))
      }
    } catch { case e: Throwable => System.err.println(s"[rag] trend skip: ${e.getMessage}") }

    if (docs.isEmpty) return "analysis=0(none)"

    val embedSvc = embed
    val writer = newWriter("analysis")
    var done = 0
    try {
      docs.grouped(256).foreach { batch =>
        val vecs = embedSvc.embed(batch.map(_._3).toSeq)
        batch.zip(vecs).foreach { case ((id, asin, text), vec) =>
          val doc = new Document()
          doc.add(new StringField("id", id, Field.Store.YES))
          doc.add(new StringField("doc_type", "analysis", Field.Store.YES))
          doc.add(new StringField("asin", asin, Field.Store.YES))
          doc.add(new TextField("text", text, Field.Store.YES))
          doc.add(new KnnFloatVectorField("vec", vec, VectorSimilarityFunction.COSINE))
          writer.addDocument(doc)
        }
        done += batch.size
        if (done % 4096 < 256) System.err.println(s"[rag] analysis indexed: $done / ${docs.size}")
      }
      writer.commit()
    } finally writer.close()
    s"analysis=${docs.size}"
  }

  // ---------- 工具 ----------
  /**
   * HNSW 参数调优（M=8/beam=40）：图构建开销降 ~2 倍，检索质量几乎无损。
   * Codec 名保持 "Lucene99"（读端用默认 Codec 即可解析段文件）。
   */
  private lazy val TunedCodec: org.apache.lucene.codecs.Codec =
    new org.apache.lucene.codecs.FilterCodec("Lucene99", org.apache.lucene.codecs.Codec.getDefault) {
      override def knnVectorsFormat(): org.apache.lucene.codecs.KnnVectorsFormat =
        new org.apache.lucene.codecs.lucene99.Lucene99HnswVectorsFormat(8, 40)
    }

  private def newWriter(name: String, append: Boolean = false): IndexWriter = {
    val dir = IndexRoot.resolve(name)
    Files.createDirectories(dir)
    val cfg = new IndexWriterConfig(new StandardAnalyzer())
    cfg.setOpenMode(if (append) IndexWriterConfig.OpenMode.CREATE_OR_APPEND
                    else IndexWriterConfig.OpenMode.CREATE)
    cfg.setRAMBufferSizeMB(256)
    cfg.setCodec(TunedCodec)
    new IndexWriter(FSDirectory.open(dir), cfg)
  }

  private def str(r: Row, col: String): String = {
    val i = r.fieldIndex(col)
    if (r.isNullAt(i)) "" else r.get(i).toString
  }

  private def seqStr(r: Row, col: String): Seq[String] = {
    val i = r.fieldIndex(col)
    if (r.isNullAt(i)) Nil
    else r.get(i) match {
      case s: Seq[_] => s.map(x => if (x == null) "" else x.toString).filter(_.nonEmpty)
      case other => Seq(other.toString).filter(_.nonEmpty)
    }
  }

  def main(args: Array[String]): Unit = {
    val spark = LocalSpark.get("rag-corpus-build")
    try println(run(spark)) finally spark.stop()
  }
}
