package com.amazonreviews.spark

import org.apache.spark.sql.{SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window

/**
 * 实验六：商品评论风险评估。
 *
 *  ProductRisk = w1*AnomalyRatio + w2*DuplicateRatio + w3*UserRiskRatio
 *              + w4*LowRatingRatio + w5*RatingVarianceScore + w6*BurstScore
 *  初始等权重 1/6；等级按分位数：low/medium/high。
 *  口径：风险代理评分，不代表商品真实质量或故障概率。
 */
object ProductRiskJob {

  def run(spark: SparkSession): String = {
    spark.sql("USE amazon_reviews")
    val bid = JobUtils.batchId("exp6")

    // ---------- 上游取各表最新 batch，避免多批次混入 ----------
    def latestBatch(table: String): Option[String] =
      try {
        spark.table(table).select(col("batch_id")).distinct()
          .collect().map(_.getString(0)).filter(_ != null).sorted.lastOption
      } catch { case _: Throwable => None }

    val anomBatch = latestBatch("review_anomaly_results")
    val dupBatch = latestBatch("duplicate_review_pairs")
    val userBatch = latestBatch("user_anomaly_results")
    // 快照一致性：三路批次必须齐全且时间戳接近，否则终止（禁止混批次生成风险分）
    val stamps = Seq(anomBatch, dupBatch, userBatch).flatten
      .flatMap(b => """\d{10,}""".r.findFirstIn(b).map(_.toLong))
    val spanOk = stamps.size >= 3 && (stamps.max - stamps.min) < 24L * 3600 * 1000
    if (!spanOk) {
      throw new IllegalStateException(
        s"upstream batches not same snapshot: anom=$anomBatch dup=$dupBatch user=$userBatch; " +
          "请先按顺序重跑 anomaly / duplicate / user_anomaly 后再计算商品风险")
    }
    JobUtils.log(s"[risk] upstream snapshot consistent: $anomBatch / $dupBatch / $userBatch")

    val prodFeat = spark.table("v_product_features").select(
      col("parent_asin"), col("review_count"), col("avg_rating"),
      col("rating_variance"), col("low_rating_ratio"))

    // 评论异常比例
    val anomAll = spark.table("review_anomaly_results")
    val anom = anomBatch
      .map(b => anomAll.filter(col("batch_id") === b)).getOrElse(anomAll)
      .filter(col("anomaly_level").isin("high", "medium"))
      .groupBy(col("parent_asin"))
      .agg(count(lit(1)).as("anomaly_cnt"))

    // 近重复比例：涉及重复关系的不同 review_id / 商品评论数
    val pairsAll = spark.table("duplicate_review_pairs")
    val pairs = dupBatch.map(b => pairsAll.filter(col("batch_id") === b)).getOrElse(pairsAll)
    val dupReviews = pairs
      .select(col("parent_asin_1").as("parent_asin"), col("review_id_1").as("review_id"))
      .union(pairs.select(col("parent_asin_2").as("parent_asin"), col("review_id_2").as("review_id")))
      .filter(col("parent_asin").isNotNull && col("review_id").isNotNull)
      .dropDuplicates("parent_asin", "review_id")
    val dup = dupReviews
      .groupBy("parent_asin")
      .agg(countDistinct("review_id").as("dup_cnt"))

    // 异常用户比例 = 异常用户数 / 该商品不同用户数
    val usersAll = spark.table("user_anomaly_results")
    val badUsers = userBatch
      .map(b => usersAll.filter(col("batch_id") === b)).getOrElse(usersAll)
      .filter(col("user_risk_score") >= 0.55)
      .select(col("user_id"))
    val prodUsers = spark.table("user_product_edges")
      .groupBy(col("parent_asin"))
      .agg(countDistinct(col("user_id")).as("total_user_cnt"))
    val userRisk = spark.table("user_product_edges")
      .join(badUsers, Seq("user_id"))
      .groupBy(col("parent_asin"))
      .agg(countDistinct(col("user_id")).as("bad_user_cnt"))

    // 评论突增：转成距 1970 的天数，rangeBetween(-30,-1) 即过去 30 个自然日
    val daily = spark.table("v_daily_product_features")
      .select(col("parent_asin"), col("review_date"), col("review_count").cast("double"))
    val dailyNum = daily
      // Hive 日度特征表可能残留表头行（review_date 字面量），先按 YYYY-MM-DD 过滤再转日期
      .filter(col("review_date").rlike("^\\d{4}-\\d{2}-\\d{2}$"))
      .withColumn("dnum", datediff(to_date(col("review_date")), lit("1970-01-01")))
    val wNum = Window.partitionBy(col("parent_asin")).orderBy(col("dnum"))
      .rangeBetween(-30L, -1L)
    val burst = dailyNum
      // 过去 30 个自然日总评论数 / 30 = 真实日均基线（无需显式补日历）
      .withColumn("sum30", sum(col("review_count")).over(wNum))
      .withColumn("baseline", coalesce(col("sum30"), lit(0.0)) / 30.0)
      .withColumn("burst", when(col("baseline") > 0, col("review_count") / col("baseline")).otherwise(0.0))
      .groupBy(col("parent_asin"))
      .agg(percentile_approx(col("burst"), lit(0.95), lit(10000)).as("burst_p95"))
      .select(col("parent_asin"), col("burst_p95"))

    // 说明：社区特征暂未纳入评分（此前读取 graph_* 却未使用，已移除无效代码）
    val joined = prodFeat
      .join(anom, Seq("parent_asin"), "left")
      .join(dup, Seq("parent_asin"), "left")
      .join(userRisk, Seq("parent_asin"), "left")
      .join(prodUsers, Seq("parent_asin"), "left")
      .join(burst, Seq("parent_asin"), "left")
      .na.fill(0.0)

    val withRatio = joined
      .withColumn("anomaly_ratio", col("anomaly_cnt") / greatest(col("review_count"), lit(1)))
      .withColumn("duplicate_ratio", col("dup_cnt") / greatest(col("review_count"), lit(1)))
      // 异常用户率：异常用户数 / 该商品不同用户数（不是评论数）
      .withColumn("user_risk_ratio",
        col("bad_user_cnt") / greatest(col("total_user_cnt"), lit(1)))
      .withColumn("low_rating_ratio", col("low_rating_ratio"))
      .withColumn("rating_variance_score", least(col("rating_variance") / 4.0, lit(1.0)))
      .withColumn("burst_score", least(col("burst_p95") / 5.0, lit(1.0)))

    // min-max 归一化到 0-1
    val normCols = Seq("anomaly_ratio", "duplicate_ratio", "user_risk_ratio",
      "low_rating_ratio", "rating_variance_score", "burst_score")
    var df = withRatio
    val statsExprs = normCols.map(c => min(col(c)).as(s"m_$c")) ++
      normCols.map(c => max(col(c)).as(s"x_$c"))
    val stats = df.agg(statsExprs.head, statsExprs.tail: _*).first()
    normCols.zipWithIndex.foreach { case (c, i) =>
      val mn = stats.getDouble(i)
      val mx = stats.getDouble(normCols.size + i)
      val span = if (mx - mn == 0) 1.0 else mx - mn
      df = df.withColumn(s"n_$c", ((col(c) - mn) / span).cast("double"))
    }

    val scored = df
      .withColumn("product_risk_score", round(
        (col("n_anomaly_ratio") + col("n_duplicate_ratio") + col("n_user_risk_ratio") +
          col("n_low_rating_ratio") + col("n_rating_variance_score") + col("n_burst_score")) / 6.0, 4))

    val q = scored.stat.approxQuantile("product_risk_score", Array(0.60, 0.85), 0.01)
    val (med, high) = (q(0), q(1))

    val out = scored
      .withColumn("risk_level", when(col("product_risk_score") >= high, lit("high"))
        .when(col("product_risk_score") >= med, lit("medium"))
        .otherwise(lit("low")))
      .withColumn("risk_reason", concat_ws("|",
        when(col("n_anomaly_ratio") > 0.6, lit("high_anomaly_ratio")),
        when(col("n_duplicate_ratio") > 0.6, lit("duplicate_reviews")),
        when(col("n_user_risk_ratio") > 0.6, lit("risky_users")),
        when(col("n_low_rating_ratio") > 0.6, lit("low_rating")),
        when(col("n_burst_score") > 0.6, lit("review_burst")),
        when(col("n_rating_variance_score") > 0.6, lit("rating_volatility"))))
      .join(spark.table("products").select(col("parent_asin"), col("title")), Seq("parent_asin"), "left")
      .select(
        col("parent_asin"),
        col("title").as("product_title"),
        col("review_count"),
        round(col("avg_rating"), 4).as("avg_rating"),
        round(col("low_rating_ratio"), 6).as("low_rating_ratio"),
        round(col("anomaly_ratio"), 6).as("anomaly_ratio"),
        round(col("duplicate_ratio"), 6).as("duplicate_ratio"),
        round(col("user_risk_ratio"), 6).as("user_risk_ratio"),
        round(col("burst_score"), 4).as("burst_score"),
        col("product_risk_score"), col("risk_level"), col("risk_reason"),
        lit(bid).as("batch_id"))

    JobUtils.saveAsHive(out, "product_risk_results", bid)
    s"exp6 done: product_risk_results (thresholds med=$med high=$high), batch=$bid"
  }

  def main(args: Array[String]): Unit = {
    val spark = LocalSpark.get("product-risk")
    try println(run(spark)) finally spark.stop()
  }
}
