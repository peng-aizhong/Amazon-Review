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

  // ---------- Isolation Forest ----------
  def buildForest(nTrees: Int = 100, sampleSize: Int = 256, seed: Long = 42L): Array[IfTree] = {
    val rng = new Random(seed)
    Array.fill(nTrees)(buildTree(sampleSize, rng, 0, math.ceil(math.log(sampleSize)).toInt + 1))
  }

  private def buildTree(n: Int, rng: Random, depth: Int, maxDepth: Int): IfTree = {
    if (n <= 1 || depth >= maxDepth) return IfTree(IfLeaf(math.max(n, 1)))
    val f = rng.nextInt(FeatureCols.size)
    val t = rng.nextDouble() // 特征已归一化到 [0,1]
    val leftN = rng.nextInt(math.max(n - 1, 1)) + 0
    val rightN = n - leftN
    if (leftN <= 0 || rightN <= 0) IfTree(IfLeaf(n))
    else IfTree(IfSplit(f, t,
      buildTree(leftN, rng, depth + 1, maxDepth).node,
      buildTree(rightN, rng, depth + 1, maxDepth).node))
  }

  def pathLength(node: IfNode, x: Array[Double], depth: Int): Double = node match {
    case IfLeaf(size) => depth + cFactor(size)
    case IfSplit(f, t, l, r) =>
      if (x(f) <= t) pathLength(l, x, depth + 1) else pathLength(r, x, depth + 1)
  }

  private def cFactor(n: Int): Double =
    if (n <= 1) 0.0
    else 2.0 * (math.log(n - 1) + 0.5772156649) - 2.0 * (n - 1) / n

  def ifScore(forest: Array[IfTree], x: Array[Double]): Double = {
    val avg = forest.map(t => pathLength(t.node, x, 0)).sum / forest.length
    math.pow(2.0, -avg / cFactor(math.max(256, 2)))
  }

  def run(spark: SparkSession): String = {
    spark.sql("USE amazon_reviews")
    val bid = JobUtils.batchId("exp2")

    // ---------- 构建特征宽表 ----------
    val reviews = spark.table("reviews")
    // 去重：review_text_features 存在重复 join 键，会导致结果行数超过 50 万
    val textFeat = spark.table("review_text_features")
      .dropDuplicates(Seq("user_id", "parent_asin", "timestamp"))
    val userFeat = spark.table("v_user_features").select(
      col("user_id"), col("review_count").as("user_review_count"))
      .dropDuplicates(Seq("user_id"))
    val prodFeat = spark.table("v_product_features").select(
      col("parent_asin"), col("review_count").as("product_review_count"))
      .dropDuplicates(Seq("parent_asin"))

    val feats = reviews.as("r")
      .join(textFeat.as("t"), Seq("user_id", "parent_asin", "timestamp"))
      .join(userFeat, Seq("user_id"))
      .join(prodFeat, Seq("parent_asin"))
      .select(
        col("user_id"), col("parent_asin"), col("rating"), col("review_date"),
        col("timestamp"), col("text"), col("title"),
        col("text_length").cast("double"), col("title_length").cast("double"),
        col("exclamation_count").cast("double"), col("question_count").cast("double"),
        col("uppercase_ratio").cast("double"), col("helpful_vote").cast("double"),
        col("user_review_count").cast("double"), col("product_review_count").cast("double"))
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

    // ---------- Isolation Forest（驱动端广播森林，mapPartitions 打分） ----------
    val forest = buildForest(100, 256, 42L)
    val bcForest = spark.sparkContext.broadcast(forest)
    val bcNames = spark.sparkContext.broadcast(FeatureCols)

    val ifUdf = udf { (v: Seq[Double]) =>
      val f = bcForest.value
      AnomalyDetectionJob.ifScore(f, v.toArray)
    }
    val vecCol = array(normCols.indices.map(i => col(s"f$i")): _*)
    val scored = normalized
      .withColumn("anomaly_score", ifUdf(vecCol))
      .withColumn("z_text", abs(col("zscore_text_length")))
      .withColumn("z_title", abs(col("zscore_title_length")))
      .withColumn("z_upper", abs(col("zscore_uppercase_ratio")))
      .withColumn("anomaly_reason",
        concat_ws("|",
          when(col("z_text") > 3, lit("text_length_zscore")),
          when(col("z_title") > 3, lit("title_length_zscore")),
          when(col("z_upper") > 3, lit("uppercase_ratio_zscore")),
          when(col("anomaly_score") > 0.62, lit("isolation_forest")),
          when(col("exclamation_count") > 5, lit("exclamation_burst"))
        ))
      .withColumn("batch_id", lit(bid))

    // 按分数分位数划等级（避免固定阈值导致全部落入同一档）
    val q = scored.stat.approxQuantile("anomaly_score", Array(0.85, 0.95), 0.01)
    val (med, high) = (q(0), q(1))
    val scoredLvl = scored
      .withColumn("anomaly_level", when(col("anomaly_score") >= high, lit("high"))
        .when(col("anomaly_score") >= med, lit("medium"))
        .when(col("anomaly_score") >= lit(0.60), lit("low"))
        .otherwise(lit("normal")))
      .select(
        col("user_id"), col("parent_asin"), col("rating"), col("review_date"),
        col("timestamp"),
        col("anomaly_score"), col("zscore_text_length"), col("zscore_title_length"),
        col("zscore_uppercase_ratio"), col("anomaly_reason"), col("anomaly_level"),
        col("batch_id"))

    // 唯一 review_id：哈希 + 序号（源数据存在完全重复评论行）
    val out = scoredLvl
      .withColumn("rn", monotonically_increasing_id())
      .withColumn("review_id", sha2(concat_ws("||",
        col("user_id"), col("parent_asin"), col("timestamp"), col("rating"),
        col("zscore_text_length"), col("rn")), 256))
      .select(
        col("review_id"), col("user_id"), col("parent_asin"), col("rating"),
        col("review_date"), col("anomaly_score"), col("zscore_text_length"),
        col("zscore_title_length"), col("zscore_uppercase_ratio"),
        col("anomaly_reason"), col("anomaly_level"), col("batch_id"))

    JobUtils.saveAsHive(out, "review_anomaly_results", bid)
    s"exp2 done: review_anomaly_results, batch=$bid"
  }

  def main(args: Array[String]): Unit = {
    val spark = LocalSpark.get("anomaly-detection")
    try println(run(spark)) finally spark.stop()
  }
}
