package com.amazonreviews.rag

import java.nio.file.{Files, Path}
import java.util.concurrent.ConcurrentHashMap

import scala.jdk.CollectionConverters._

import org.apache.lucene.analysis.standard.StandardAnalyzer
import org.apache.lucene.document.{Document, IntPoint}
import org.apache.lucene.index._
import org.apache.lucene.search._
import org.apache.lucene.store.FSDirectory

/**
 * 混合检索器：BM25 精确匹配 + HNSW 向量语义检索，RRF 融合排序。
 * 三个知识库（products / reviews / analysis）分别检索后按问题路由合并。
 */
class HybridRetriever {

  private class IndexHolder(val dir: FSDirectory, reader0: DirectoryReader) {
    @volatile var reader: DirectoryReader = reader0
    @volatile var searcher: IndexSearcher = new IndexSearcher(reader0)
    def refresh(): Unit = {
      val nr = DirectoryReader.openIfChanged(reader)
      if (nr != null) {
        reader.close()
        reader = nr
        searcher = new IndexSearcher(nr)
      }
    }
  }

  private val holders = new ConcurrentHashMap[String, IndexHolder]()

  private def holder(name: String): Option[IndexHolder] = {
    val path = RagCorpusBuilder.IndexRoot.resolve(name)
    if (!Files.exists(path)) return None
    try {
      if (!DirectoryReader.indexExists(FSDirectory.open(path))) return None
    } catch { case _: Throwable => return None }
    val existing = holders.get(name)
    if (existing != null) {
      existing.refresh()
      Option(existing)
    } else {
      val dir = FSDirectory.open(path)
      val reader = DirectoryReader.open(dir)
      val h = new IndexHolder(dir, reader)
      holders.put(name, h)
      Option(h)
    }
  }

  def docCount(name: String): Int = holder(name).map(_.reader.numDocs()).getOrElse(0)

  case class Hit(
      id: String, docType: String, asin: String, text: String,
      title: String, body: String, rating: String, reviewDate: String,
      helpfulVote: String, verified: String,
      bm25Score: Float, vecScore: Float, rrfScore: Double
  )

  /**
   * 双路检索 + RRF 融合。
   * @param queryText   问题/查询文本（BM25）
   * @param queryVec    查询向量（KNN）
   * @param asinFilter  限定商品（空=不限）
   * @param lowRatingOnly 仅低评分评论（1-2 星）
   */
  def search(
      collection: String,
      queryText: String,
      queryVec: Array[Float],
      asinFilter: String = "",
      lowRatingOnly: Boolean = false,
      topK: Int = 10,
      mode: String = "rrf"
  ): Seq[Hit] = {
    val h = holder(collection).getOrElse(return Nil)

    // ---- BM25 路（Boolean：text MUST + asin/filter SHOULD）----
    val bq = new BooleanQuery.Builder()
    val clean = queryText.replaceAll("[\\p{Punct}&&[^-]]", " ").trim
    if (clean.nonEmpty) {
        // 只取 ASCII 词项：中文虚词在英文索引里永不命中，白白挤占词位
        val terms = clean.split("\\s+")
          .filter(t => t.length > 1 && t.forall(c => c < 128 && c.isLetterOrDigit))
          .map(_.toLowerCase).distinct.take(24)
        if (terms.nonEmpty) {
          val should = new BooleanQuery.Builder()
          terms.foreach { t =>
            should.add(new BoostQuery(new TermQuery(new Term("text", t)), 2.0f), BooleanClause.Occur.SHOULD)
          }
          bq.add(should.build(), BooleanClause.Occur.MUST)
        }
    }
    if (asinFilter.nonEmpty)
      bq.add(new TermQuery(new Term("asin", asinFilter)), BooleanClause.Occur.FILTER)
    if (lowRatingOnly)
      bq.add(IntPoint.newRangeQuery("rating_i", 1, 2), BooleanClause.Occur.FILTER)
    // 无文本条件时给 match_all，避免空查询
    if (clean.isEmpty && asinFilter.isEmpty) bq.add(new MatchAllDocsQuery(), BooleanClause.Occur.SHOULD)

    val bm25Hits: Map[String, Float] =
      try {
        val q = bq.build()
        h.searcher.search(q, topK * 4).scoreDocs
          .map(sd => docId(h, sd.doc) -> sd.score).toMap
      } catch { case _: Throwable => Map.empty }

    // ---- 向量路（过滤条件下推 Lucene KNN，避免"先检索再过滤"导致证据不足）----
    val vecHits: Map[String, Float] =
      if (queryVec == null || queryVec.isEmpty) Map.empty
      else {
        try {
          val k = math.max(topK * 8, 40)
          val filterClauses = scala.collection.mutable.ArrayBuffer[Query]()
          if (asinFilter.nonEmpty)
            filterClauses += new TermQuery(new Term("asin", asinFilter))
          if (lowRatingOnly)
            filterClauses += IntPoint.newRangeQuery("rating_i", 1, 2)
          val filterQ: Query =
            if (filterClauses.isEmpty) null
            else if (filterClauses.size == 1) filterClauses.head
            else {
              val fb = new BooleanQuery.Builder()
              filterClauses.foreach(c => fb.add(c, BooleanClause.Occur.FILTER))
              fb.build()
            }
          val knnQ: Query =
            if (filterQ == null) new KnnFloatVectorQuery("vec", queryVec, k)
            else new KnnFloatVectorQuery("vec", queryVec, k, filterQ)
          h.searcher.search(knnQ, k).scoreDocs
            .map(sd => docId(h, sd.doc) -> sd.score).toMap
        } catch { case _: Throwable => Map.empty }
      }

    // ---- 排序模式：bm25 / vec / rrf（默认）/ rrf_rerank ----
    val rrfK = 60.0
    val poolSize = if (mode == "rrf_rerank") math.max(topK * 3, 24) else topK
    val candidates: Seq[(String, Double)] =
      if (mode == "bm25")
        bm25Hits.toSeq.sortBy(-_._2).take(topK).map(x => x._1 -> x._2.toDouble)
      else if (mode == "vec")
        vecHits.toSeq.sortBy(-_._2).take(topK).map(x => x._1 -> x._2.toDouble)
      else {
        val allIds = (bm25Hits.keySet ++ vecHits.keySet).toSeq
        val bm25Rank = bm25Hits.toSeq.sortBy(-_._2).map(_._1).zipWithIndex.toMap
        val vecRank = vecHits.toSeq.sortBy(-_._2).map(_._1).zipWithIndex.toMap
        allIds.map { id =>
          val s = (if (bm25Rank.contains(id)) 1.0 / (rrfK + bm25Rank(id) + 1) else 0.0) +
                  (if (vecRank.contains(id)) 1.0 / (rrfK + vecRank(id) + 1) else 0.0)
          id -> s
        }.sortBy(-_._2).take(poolSize)
      }

    // ---- 取回文档 ----
    val hits0: Seq[Hit] = candidates.flatMap { case (id, rrf) =>
      val term = new Term("id", id)
      val sd = h.searcher.search(new TermQuery(term), 1).scoreDocs.headOption
      sd.map { s =>
        val d = h.searcher.storedFields().document(s.doc)
        Hit(
          id = id,
          docType = Option(d.get("doc_type")).getOrElse(""),
          asin = Option(d.get("asin")).getOrElse(""),
          text = Option(d.get("text")).getOrElse(""),
          title = Option(d.get("title")).getOrElse(""),
          body = Option(d.get("body")).getOrElse(""),
          rating = Option(d.get("rating")).getOrElse(""),
          reviewDate = Option(d.get("review_date")).getOrElse(""),
          helpfulVote = Option(d.get("helpful_vote")).getOrElse(""),
          verified = Option(d.get("verified_purchase")).getOrElse(""),
          bm25Score = bm25Hits.getOrElse(id, 0f),
          vecScore = vecHits.getOrElse(id, 0f),
          rrfScore = rrf
        )
      }
    }

    // ---- 交叉编码器重排（可选）：对 RRF 候选池逐对打分后取 topK ----
    val hits: Seq[Hit] =
      if (mode == "rrf_rerank" && hits0.nonEmpty) {
        val docTexts = hits0.map(h => s"${h.title} ${h.body}".trim.take(600))
        val rs = Reranker.scoreBatch(queryText, docTexts)
        hits0.zip(rs).sortBy { case (_, sc) => -sc }.map(_._1).take(topK)
      } else hits0

    // ASIN 精确回退：关键词未命中时仍返回该商品/该商品评论（按有用票数排序）
    if (hits.isEmpty && asinFilter.nonEmpty) {
      val fb = new BooleanQuery.Builder()
      fb.add(new TermQuery(new Term("asin", asinFilter)), BooleanClause.Occur.FILTER)
      if (lowRatingOnly) fb.add(IntPoint.newRangeQuery("rating_i", 1, 2), BooleanClause.Occur.FILTER)
      fb.add(new MatchAllDocsQuery(), BooleanClause.Occur.SHOULD)
      val sds = h.searcher.search(fb.build(), topK).scoreDocs
      return sds.map { s =>
        val d = h.searcher.storedFields().document(s.doc)
        Hit(
          id = d.get("id"), docType = Option(d.get("doc_type")).getOrElse(""),
          asin = asinFilter, text = Option(d.get("text")).getOrElse(""),
          title = Option(d.get("title")).getOrElse(""),
          body = Option(d.get("body")).getOrElse(""),
          rating = Option(d.get("rating")).getOrElse(""),
          reviewDate = Option(d.get("review_date")).getOrElse(""),
          helpfulVote = Option(d.get("helpful_vote")).getOrElse(""),
          verified = Option(d.get("verified_purchase")).getOrElse(""),
          bm25Score = 0f, vecScore = 0f, rrfScore = 0.0
        )
      }
    }
    hits
  }

  private def docId(h: IndexHolder, docNo: Int): String =
    h.searcher.storedFields().document(docNo).get("id")

  def statusJson: String = {
    val names = Seq("products", "reviews", "analysis")
    names.map(n => s""""$n":${docCount(n)}""").mkString("{", ",", "}")
  }
}
