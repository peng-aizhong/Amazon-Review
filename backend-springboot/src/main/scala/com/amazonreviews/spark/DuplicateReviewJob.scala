package com.amazonreviews.spark

import java.security.MessageDigest

import org.apache.spark.ml.feature.MinHashLSH
import org.apache.spark.ml.linalg.{Vectors, VectorUDT}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

/**
 * 实验三：近重复评论发现。
 *
 *  算法一 SHA1 完全重复（text_sha1 分组）
 *  算法二 SimHash（Scala 自实现，N-Gram + 64 位指纹 + 汉明距离）
 *  算法三 MinHash 自定义实现（非 Spark MLlib MinHashLSH）：
 *    16 独立 hash 签名做候选粗筛 + 真实词袋 Jaccard 打分
 *
 * 输出 duplicate_review_pairs / duplicate_review_groups
 */
object DuplicateReviewJob {

  // ---------- SimHash ----------
  def ngrams(s: String, n: Int = 3): Seq[String] = {
    val t = s.toLowerCase.replaceAll("\\s+", " ").trim
    if (t.length < n) Seq(t)
    else t.sliding(n).toSeq
  }

  def simhash(s: String): Long = {
    val bits = Array.fill(64)(0)
    ngrams(s).foreach { g =>
      val md = java.security.MessageDigest.getInstance("SHA-1")
      val dig = md.digest(g.getBytes("UTF-8"))
      val v = (0 until 8).map(i => (dig(i).toLong) & 0xff).foldLeft(0L)((a, b) => (a << 8) | b)
      var i = 0
      while (i < 64) {
        if (((v >> i) & 1) == 1) bits(i) += 1 else bits(i) -= 1
        i += 1
      }
    }
    var fp = 0L
    var i = 0
    while (i < 64) {
      if (bits(i) > 0) fp |= (1L << i)
      i += 1
    }
    fp
  }

  def hamming(a: Long, b: Long): Int = java.lang.Long.bitCount(a ^ b)

  def run(spark: SparkSession): String = {
    spark.sql("USE amazon_reviews")
    val bid = JobUtils.batchId("exp3")
    import spark.implicits._

    val reviews = spark.table("reviews")
      .select(col("user_id"), col("parent_asin"), col("timestamp"),
        col("review_date"), col("text"), col("title"))
    val textFeat = spark.table("review_text_features")
      .select(col("user_id"), col("parent_asin"), col("timestamp"),
        col("text_sha1"), col("text_length"))

    val base = reviews.join(textFeat, Seq("user_id", "parent_asin", "timestamp"))
      // 加运行内序号，避免同键毫秒级重复导致 review_id 冲突
      .withColumn("rn", monotonically_increasing_id())
      .withColumn("review_id", sha2(concat_ws("||",
        col("user_id"), col("parent_asin"), col("timestamp"), col("rn")), 256))

    // ---------- 算法一：SHA1 完全重复（lead 配对，避免 first/last 自配对） ----------
    val exactDup = base.groupBy(col("text_sha1"))
      .agg(count(lit(1)).as("dup_count"),
        countDistinct(col("user_id")).as("user_count"),
        countDistinct(col("parent_asin")).as("product_count"),
        min(col("timestamp")).as("first_timestamp"),
        max(col("timestamp")).as("last_timestamp"))
      .filter(col("dup_count") >= 2)

    val dupHashes = exactDup.select(col("text_sha1"))
    val wDup = org.apache.spark.sql.expressions.Window
      .partitionBy(col("text_sha1")).orderBy(col("timestamp"), col("user_id"))
    val exactPairs = base.join(dupHashes, Seq("text_sha1"))
      .select(col("text_sha1"), col("review_id"), col("user_id"), col("parent_asin"),
        col("timestamp"), col("text"),
        lead(col("review_id"), 1).over(wDup).as("next_id"),
        lead(col("user_id"), 1).over(wDup).as("next_user"),
        lead(col("parent_asin"), 1).over(wDup).as("next_asin"),
        lead(col("timestamp"), 1).over(wDup).as("next_ts"),
        lead(col("text"), 1).over(wDup).as("next_text"))
      .filter(col("next_id").isNotNull && col("review_id") =!= col("next_id"))
      .select(
        col("review_id").as("review_id_1"), col("next_id").as("review_id_2"),
        col("user_id").as("user_id_1"), col("next_user").as("user_id_2"),
        col("parent_asin").as("parent_asin_1"), col("next_asin").as("parent_asin_2"),
        col("timestamp").as("timestamp_1"), col("next_ts").as("timestamp_2"),
        col("text").as("text_1"), col("next_text").as("text_2"),
        lit(1.0).as("similarity"), lit("sha1").as("similarity_method"))
      .limit(20000)

    // ---------- 算法二：SimHash 近重复（同商品内窗口比较，控制规模） ----------
    // 相似度 = 1 - 汉明距离/64（位越接近越相似）
    val simUdf = udf((s: String) => simhash(s))
    val hamSimUdf = udf((a: Long, b: Long) => 1.0 - hamming(a, b).toDouble / 64.0)
    val withSim = base
      .filter(col("text_length") >= 30)
      .withColumn("simhash", simUdf(col("text")))
      .select(col("review_id"), col("user_id"), col("parent_asin"), col("timestamp"), col("text"), col("simhash"))
      .limit(80000)

    // 同商品窗口内相邻 5 条都比一遍，扩大候选
    val wS = org.apache.spark.sql.expressions.Window
      .partitionBy(col("parent_asin")).orderBy(col("timestamp"))
    var candidates = withSim
    (1 to 5).foreach { k =>
      val c = withSim
        .withColumn("prev_id", lag(col("review_id"), k).over(wS))
        .withColumn("prev_user", lag(col("user_id"), k).over(wS))
        .withColumn("prev_asin", lag(col("parent_asin"), k).over(wS))
        .withColumn("prev_ts", lag(col("timestamp"), k).over(wS))
        .withColumn("prev_sh", lag(col("simhash"), k).over(wS))
        .withColumn("prev_text", lag(col("text"), k).over(wS))
        .filter(col("prev_id").isNotNull && col("review_id") > col("prev_id"))
        .withColumn("sim", hamSimUdf(col("simhash"), col("prev_sh")))
        .filter(col("sim") >= 0.80) // 至少 80% 位相同才算近重复
        .select(
          col("prev_id").as("review_id_1"), col("review_id").as("review_id_2"),
          col("prev_user").as("user_id_1"), col("user_id").as("user_id_2"),
          col("prev_asin").as("parent_asin_1"), col("parent_asin").as("parent_asin_2"),
          col("prev_ts").as("timestamp_1"), col("timestamp").as("timestamp_2"),
          col("prev_text").as("text_1"), col("text").as("text_2"),
          col("sim").as("similarity"), lit("simhash").as("similarity_method"))
      candidates = if (k == 1) c else candidates.union(c)
    }
    val simPairs = candidates.distinct().limit(20000)

    // ---------- 算法三：MinHash 近重复 ----------
    // 思路：MinHash 签名只负责「找候选」，最终相似度用真实词袋 Jaccard 计算，
    // 这样展示的分数能和评论原文对得上（避免弱哈希把不相似文本误判成 1.00）。
    val tokensUdf = udf { (s: String) =>
      s.toLowerCase.split("\\W+").filter(_.length >= 3).distinct.toSeq
    }
    // 16 个独立哈希（不同 seed），避免同一 token 赢下所有槽位导致签名退化
    val minhashUdf = udf { (tokens: Seq[String]) =>
      val sig = Array.fill(16)(Int.MaxValue)
      tokens.foreach { t =>
        var i = 0
        while (i < 16) {
          val h = Math.floorMod(scala.util.hashing.MurmurHash3.stringHash(t, i * 7919 + 104729), Int.MaxValue)
          if (h < sig(i)) sig(i) = h
          i += 1
        }
      }
      sig.toSeq
    }
    // 真实 Jaccard：|A∩B| / |A∪B|
    val jaccardTokensUdf = udf { (a: String, b: String) =>
      val sa = a.toLowerCase.split("\\W+").filter(_.length >= 3).toSet
      val sb = b.toLowerCase.split("\\W+").filter(_.length >= 3).toSet
      if (sa.isEmpty || sb.isEmpty) 0.0
      else sa.intersect(sb).size.toDouble / sa.union(sb).size
    }
    // 签名位置一致比例（仅作候选过滤，不作为展示分数）
    val sigMatchUdf = udf { (a: Seq[Int], b: Seq[Int]) =>
      if (a == null || b == null || a.isEmpty || b.isEmpty) 0.0
      else a.zip(b).count { case (x, y) => x == y }.toDouble / a.length
    }

    val mhBase = base
      .filter(col("text_length") >= 30)
      .select(col("review_id"), col("user_id"), col("parent_asin"), col("timestamp"), col("text"))
      .limit(60000)
      .withColumn("tokens", tokensUdf(col("text")))
      .withColumn("sig", minhashUdf(col("tokens")))
      .select(col("review_id"), col("user_id"), col("parent_asin"), col("timestamp"), col("text"), col("sig"))

    // 同商品内相邻 10 条比较，扩大候选
    val wM = org.apache.spark.sql.expressions.Window
      .partitionBy(col("parent_asin")).orderBy(col("timestamp"))
    var mhCandidates = mhBase.limit(0)
    (1 to 10).foreach { k =>
      val c = mhBase
        .withColumn("prev_id", lag(col("review_id"), k).over(wM))
        .withColumn("prev_user", lag(col("user_id"), k).over(wM))
        .withColumn("prev_asin", lag(col("parent_asin"), k).over(wM))
        .withColumn("prev_ts", lag(col("timestamp"), k).over(wM))
        .withColumn("prev_sig", lag(col("sig"), k).over(wM))
        .withColumn("prev_text", lag(col("text"), k).over(wM))
        .filter(col("prev_id").isNotNull && col("review_id") > col("prev_id"))
        .withColumn("sig_match", sigMatchUdf(col("sig"), col("prev_sig")))
        // 候选：签名弱一致即可（MinHash 粗筛）
        .filter(col("sig_match") >= 0.3)
        .withColumn("sim", jaccardTokensUdf(col("text"), col("prev_text")))
        // 最终分数：真实词袋 Jaccard ≥ 0.50
        .filter(col("sim") >= 0.50)
        .select(
          col("prev_id").as("review_id_1"), col("review_id").as("review_id_2"),
          col("prev_user").as("user_id_1"), col("user_id").as("user_id_2"),
          col("prev_asin").as("parent_asin_1"), col("parent_asin").as("parent_asin_2"),
          col("prev_ts").as("timestamp_1"), col("timestamp").as("timestamp_2"),
          col("prev_text").as("text_1"), col("text").as("text_2"),
          col("sim").as("similarity"), lit("minhash").as("similarity_method"))
      mhCandidates = if (k == 1) c else mhCandidates.union(c)
    }
    val lshPairs = mhCandidates.distinct().limit(50000)

    // 合并三路 pairs（过滤自配对）
    val allPairs = exactPairs.union(simPairs).union(lshPairs)
      .filter(col("review_id_1") =!= col("review_id_2"))
      .withColumn("batch_id", lit(bid))
    JobUtils.saveAsHive(allPairs, "duplicate_review_pairs", bid)

    // groups：用连通分量作为真实重复组（A-B, B-C, D → 2 组）
    import org.apache.spark.graphx.{Edge, Graph}
    val pairRdd = allPairs.select(col("review_id_1"), col("review_id_2")).as[(String, String)].rdd
    val idNodes = pairRdd.flatMap { case (a, b) => Seq(a, b) }.distinct()
      .zipWithUniqueId().map { case (rid, uid) => (uid, rid) }
    val ridToUid = idNodes.map { case (uid, rid) => (rid, uid) }
    val ccEdges = pairRdd.map { case (a, b) => (a, b) }
      .join(ridToUid).map { case (_, (b, ua)) => (b, ua) }
      .join(ridToUid).map { case (b, (ua, ub)) => Edge(ua, ub, 1.0) }
    val ccGraph = Graph(idNodes, ccEdges, "")
    val uidToRoot = ccGraph.connectedComponents().vertices // (uid, root)
    val ridToRoot = uidToRoot.join(idNodes)
      .map { case (uid, (root, rid)) => (rid, root) }
    val rootIds = uidToRoot.map(_._2).distinct().count()

    // 评论元数据（从 pair 两端展开）
    val metaA = allPairs.select(col("review_id_1").as("review_id"),
      col("user_id_1").as("user_id"), col("parent_asin_1").as("parent_asin"),
      col("timestamp_1").as("timestamp"))
    val metaB = allPairs.select(col("review_id_2").as("review_id"),
      col("user_id_2").as("user_id"), col("parent_asin_2").as("parent_asin"),
      col("timestamp_2").as("timestamp"))
    val meta = metaA.union(metaB).dropDuplicates("review_id")
    val metaCc = meta.join(ridToRoot.toDF("review_id", "root"), Seq("review_id"))

    val simByRoot = allPairs
      .join(ridToRoot.toDF("review_id_1", "root"), Seq("review_id_1"))
      .groupBy(col("root"))
      .agg(avg(col("similarity")).as("average_similarity"))

    val groups = metaCc.groupBy(col("root"))
      .agg(
        countDistinct(col("review_id")).as("review_count"),
        countDistinct(col("user_id")).as("user_count"),
        countDistinct(col("parent_asin")).as("product_count"),
        min(col("timestamp")).as("first_timestamp"),
        max(col("timestamp")).as("last_timestamp"))
      .join(simByRoot, Seq("root"), "left")
      .withColumn("group_id", sha2(col("root").cast("string"), 256))
      .select(col("group_id"), col("review_count"), col("user_count"), col("product_count"),
        round(coalesce(col("average_similarity"), lit(0.0)), 4).as("average_similarity"),
        col("first_timestamp"), col("last_timestamp"), lit(bid).as("batch_id"))
      .limit(50000)
    JobUtils.saveAsHive(groups, "duplicate_review_groups", bid)

    s"exp3 done: pairs/groups (connected_components=$rootIds), batch=$bid"
  }

  def main(args: Array[String]): Unit = {
    val spark = LocalSpark.get("duplicate-reviews")
    try println(run(spark)) finally spark.stop()
  }
}
