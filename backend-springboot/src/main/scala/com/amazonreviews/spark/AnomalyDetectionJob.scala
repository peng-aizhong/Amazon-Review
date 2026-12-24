package com.amazonreviews.spark

import scala.util.Random

import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

/**
 * 实验二：评论异常检测（无监督，无虚假标签）。
 *
 *  算法一 Z-Score：text_length / title_length / uppercase_ratio 等连续变量 |Z|>3 标记
 *  算法二 Isolation Forest：Scala 自实现（树 100、子采样 256、固定种子）
 *
 * 输出 review_anomaly_results：anomaly_score / zscore_* / anomaly_reason / anomaly_level
 */
object AnomalyDetectionJob {

  case class IfTree(node: IfNode)
  sealed trait IfNode
  case class IfLeaf(size: Int) extends IfNode
  case class IfSplit(feature: Int, threshold: Double, left: IfNode, right: IfNode) extends IfNode

  /** 特征列顺序（与向量下标一致） */
  val FeatureCols: Seq[String] = Seq(
    "text_length", "title_length", "exclamation_count", "question_count",
    "uppercase_ratio", "rating", "helpful_vote", "user_review_count", "product_review_count")

  // ---------- Isolation Forest（真实样本建树） ----------
  /** 每棵树用真实特征样本递归划分；样本为空/单点或达到最大深度则停 */
  def buildTree(samples: Array[Array[Double]], rng: Random, depth: Int, maxDepth: Int): IfNode = {
    val n = samples.length
    if (n <= 1 || depth >= maxDepth)
      return IfLeaf(math.max(n, 1))

    // 只在取值有跨度的特征上划分
    val nFeat = samples(0).length
    val candidates = (0 until nFeat).filter { f =>
      var mn = samples(0)(f); var mx = mn
      var i = 1
      while (i < n) {
        val v = samples(i)(f)
        if (v < mn) mn = v
        if (v > mx) mx = v
        i += 1
      }
      mx > mn
    }
    if (candidates.isEmpty) return IfLeaf(n)

    val f = candidates(rng.nextInt(candidates.length))
    var mn = samples(0)(f); var mx = mn
    var i = 1
    while (i < n) {
      val v = samples(i)(f)
      if (v < mn) mn = v
      if (v > mx) mx = v
      i += 1
    }
    // 在实际 [min, max] 内随机切分
    val t = mn + (mx - mn) * rng.nextDouble()

    val leftBuf = scala.collection.mutable.ArrayBuffer.empty[Array[Double]]
    val rightBuf = scala.collection.mutable.ArrayBuffer.empty[Array[Double]]
    samples.foreach { x =>
      if (x(f) <= t) leftBuf += x else rightBuf += x
    }
    // 一侧为空则不再无限递归
    if (leftBuf.isEmpty || rightBuf.isEmpty) return IfLeaf(n)

    IfSplit(f, t,
      buildTree(leftBuf.toArray, rng, depth + 1, maxDepth),
      buildTree(rightBuf.toArray, rng, depth + 1, maxDepth))
  }

  /** 从真实样本构建森林：每棵树无放回抽样 sampleSize 条 */
  def buildForest(
      samples: Array[Array[Double]],
      nTrees: Int = 100,
      sampleSize: Int = 256,
      seed: Long = 42L): Array[IfTree] = {
    if (samples.isEmpty)
      throw new IllegalStateException("Isolation Forest training samples are empty")
    val rng = new Random(seed)
    Array.fill(nTrees) {
      val n = samples.length
      val m = math.min(sampleSize, n)
      // 无放回抽样，避免同一棵树重复抽中同一条
      val picked = rng.shuffle(samples.toSeq).take(m).toArray
      val depth = math.ceil(math.log(math.max(m, 2)) / math.log(2.0)).toInt
      IfTree(buildTree(picked, rng, 0, depth))
    }
  }

  def pathLength(node: IfNode, x: Array[Double], depth: Int): Double = node match {
    case IfLeaf(size) => depth + cFactor(size)
    case IfSplit(f, t, l, r) =>
      if (x(f) <= t) pathLength(l, x, depth + 1) else pathLength(r, x, depth + 1)
  }

  /** 调和数精确计算路径长度校正（小样本比欧拉近似更准） */
  def cFactor(n: Int): Double = {
    if (n <= 1) 0.0
    else {
      var h = 0.0
      var i = 1
      while (i <= n - 1) { h += 1.0 / i; i += 1 }
      2.0 * h - 2.0 * (n - 1).toDouble / n
    }
  }

  /** 异常分数 2^(-E(h(x))/c(n))；分母用实际子采样规模 */
  def ifScore(forest: Array[IfTree], x: Array[Double], sampleSize: Int = 256): Double = {
    if (forest.isEmpty) return 0.5
    val avg = forest.map(t => pathLength(t.node, x, 0)).sum / forest.length
    val c = cFactor(math.max(sampleSize, 2))
    if (c == 0) 0.5 else math.pow(2.0, -avg / c)
  }

  def run(spark: SparkSession): String = {
    spark.sql("USE amazon_reviews")
    val bid = JobUtils.batchId("exp2")

    // ---------- 构建特征宽表 ----------
    val reviewsRaw = spark.table("reviews")
    // 去重：review_text_features 存在重复 join 键，会导致结果行数超过 50 万
    val textFeatRaw = spark.table("review_text_features")
      .dropDuplicates(Seq("user_id", "parent_asin", "timestamp"))
    // 统一 review_id（采集阶段有则用，无则确定性生成），后续输出与关联均以此为准
    val reviews = JobUtils.ensureReviewId(reviewsRaw)
    val textFeat = JobUtils.ensureReviewId(textFeatRaw)
    val joinKeys =
      if (reviews.columns.contains("review_id") && textFeat.columns.contains("review_id"))
        Seq("review_id")
      else Seq("user_id", "parent_asin", "timestamp")
    val userFeat = spark.table("v_user_features").select(
      col("user_id"), col("review_count").as("user_review_count"))
      .dropDuplicates(Seq("user_id"))
    val prodFeat = spark.table("v_product_features").select(
      col("parent_asin"), col("review_count").as("product_review_count"))
      .dropDuplicates(Seq("parent_asin"))

    // 先显式挑选 r/t 两侧列（两表都有 user_id/parent_asin/timestamp，按 review_id join 后须加前缀）
    val joined = reviews.as("r")
      .join(textFeat.as("t"), joinKeys)
      .select(
        col("r.review_id"), col("r.user_id"), col("r.parent_asin"), col("r.rating"),
        col("r.review_date"), col("r.timestamp"), col("r.text"), col("r.title"),
        col("t.text_length").cast("double").as("text_length"),
        col("t.title_length").cast("double").as("title_length"),
        col("t.exclamation_count").cast("double").as("exclamation_count"),
        col("t.question_count").cast("double").as("question_count"),
        col("t.uppercase_ratio").cast("double").as("uppercase_ratio"),
        col("r.helpful_vote").cast("double").as("helpful_vote"))
    val feats = joined
      .join(userFeat.select(col("user_id"), col("user_review_count").cast("double")), Seq("user_id"))
      .join(prodFeat.select(col("parent_asin"), col("product_review_count").cast("double")), Seq("parent_asin"))
      .na.fill(0.0)

    // ---------- Z-Score ----------
    val zCols = Seq("text_length", "title_length", "uppercase_ratio")
    var zStats = feats
    zCols.foreach { c =>
      val m = feats.agg(avg(col(c)).as("m"), stddev(col(c)).as("s")).first()
      val mean = m.getDouble(0); val sd = if (m.isNullAt(1)) 1.0 else m.getDouble(1)
      val safeSd = if (sd.isNaN || sd == 0) 1.0 else sd
      zStats = zStats.withColumn(s"zscore_$c", (col(c) - mean) / safeSd)
    }

    // ---------- 特征归一化（min-max）供 IF ----------
    val normCols = FeatureCols
    val aggExprs = normCols.map(c => min(col(c)).as(s"min_$c")) ++
      normCols.map(c => max(col(c)).as(s"max_$c"))
    val minmax = feats.agg(aggExprs.head, aggExprs.tail: _*).first()

    val normExprs = normCols.zipWithIndex.map { case (c, i) =>
      val mn = minmax.getAs[Double](i)
      val mx = minmax.getAs[Double](normCols.size + i)
      val span = if (mx - mn == 0) 1.0 else mx - mn
      ((col(c) - mn) / span).as(s"f$i")
    }
    val selectCols: Seq[org.apache.spark.sql.Column] =
      zStats.columns.map(c => col(c)).toSeq ++ normExprs
    val normalized = zStats.select(selectCols: _*)

    // ---------- Isolation Forest：从真实样本建树 ----------
    // 抽 25600 条特征样本到 Driver，100 棵树 × 每棵 256 条
    val vecCol = array(normCols.indices.map(i => col(s"f$i")): _*)
    // 随机抽样 25600 条特征样本（固定种子，可复现）
    val trainSample = normalized
      .select(vecCol.as("v"))
      .orderBy(rand(42L))
      .limit(25600)
      .collect()
      .map(_.getSeq[Double](0).toArray)

    val sampleSize = 256
    val forest = buildForest(trainSample, nTrees = 100, sampleSize = sampleSize, seed = 42L)
    println(s"[exp2] IfForest trained: trees=${forest.length}, samples=${trainSample.length}, " +
      s"sampleSize=$sampleSize, features=${FeatureCols.size}")
    val bcForest = spark.sparkContext.broadcast(forest)

    val ifUdf = udf { (v: Seq[Double]) =>
      AnomalyDetectionJob.ifScore(bcForest.value, v.toArray, sampleSize)
    }
    val scored = normalized
      .withColumn("anomaly_score", ifUdf(vecCol))
      .withColumn("z_text", abs(col("zscore_text_length")))
      .withColumn("z_title", abs(col("zscore_title_length")))
      .withColumn("z_upper", abs(col("zscore_uppercase_ratio")))
      .withColumn("batch_id", lit(bid))

    // 分数分布校验（不能全 0/全 1/全相同）
    val scoreStat = scored.agg(
      min(col("anomaly_score")).as("smin"),
      max(col("anomaly_score")).as("smax"),
      avg(col("anomaly_score")).as("savg"),
      stddev(col("anomaly_score")).as("ssd")).first()
    println(f"[exp2] anomaly_score min=${scoreStat.getDouble(0)}%.4f " +
      f"max=${scoreStat.getDouble(1)}%.4f avg=${scoreStat.getDouble(2)}%.4f " +
      f"sd=${scoreStat.getDouble(3)}%.4f")

    // 按分数分位数划等级（相对风险分层，不是欺诈概率）
    val q = scored.stat.approxQuantile("anomaly_score", Array(0.85, 0.95), 0.01)
    val (med, high) = (q(0), q(1))
    // 口径统一：isolation_forest 原因与 medium/high 等级共用同一分位阈值
    val scoredLvl = scored
      .withColumn("anomaly_reason",
        concat_ws("|",
          when(col("z_text") > 3, lit("text_length_zscore")),
          when(col("z_title") > 3, lit("title_length_zscore")),
          when(col("z_upper") > 3, lit("uppercase_ratio_zscore")),
          when(col("anomaly_score") >= lit(med), lit("isolation_forest")),
          when(col("exclamation_count") > 5, lit("exclamation_burst"))
        ))
      .withColumn("anomaly_level", when(col("anomaly_score") >= lit(high), lit("high"))
        .when(col("anomaly_score") >= lit(med), lit("medium"))
        .when(col("anomaly_score") >= lit(0.60), lit("low"))
        .otherwise(lit("normal")))
      .select(
        col("review_id"),
        col("user_id"), col("parent_asin"), col("rating"), col("review_date"),
        col("timestamp"),
        col("anomaly_score"), col("zscore_text_length"), col("zscore_title_length"),
        col("zscore_uppercase_ratio"), col("anomaly_reason"), col("anomaly_level"),
        col("batch_id"))

    // review_id 沿用统一入口生成的 ID，不再此处重新生成
    val out = scoredLvl

    JobUtils.saveAsHive(out, "review_anomaly_results", bid)
    s"exp2 done: review_anomaly_results, batch=$bid"
  }

  def main(args: Array[String]): Unit = {
    val spark = LocalSpark.get("anomaly-detection")
    try println(run(spark)) finally spark.stop()
  }
}
