package com.amazonreviews.spark

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window

/**
 * 实验四：基于行为特征的用户异常风险识别（无真实刷评标签口径）。
 *
 * 设计要点（修复"2 条评论即 1.000 高风险"问题）：
 *  1) 样本充分性分层：1~2 条证据不足(权重0)、3~5 条低置信度(0.5)、
 *     6~10 条初步评估(0.8)、>=11 条综合判断(1.0)。证据不足单独成级，不参与高风险判定。
 *  2) 归一化分位数仅在「评论数>=3」的可评估用户上计算，避免被 96.5% 的单评论用户拉成 P95=0。
 *  3) burst 用「短间隔占比」与「24h 评论集中度」的较大值（max 而非 sum），避免重复计数；
 *     评论频率用 >=7 天的活跃跨度下限，避免同日 2 条评论得到 2.0 条/天的极端值；
 *     评分模式乘以样本阻尼 min(n_reviews/10,1)，防止 2 条全五星即满分。
 *  4) 输出四维分项得分、加权贡献、原始分、置信权重、触发规则与规则明细，支持逐用户解释。
 *
 *  UserRisk = confidence * (0.25*F + 0.35*B + 0.30*P + 0.10*A)
 */
object UserAnomalyJob {

  def run(spark: SparkSession): String = {
    spark.sql("USE amazon_reviews")
    val bid = JobUtils.batchId("exp4")

    val reviews = spark.table("reviews")
      .select(col("user_id"), col("parent_asin"), col("timestamp"), col("rating"), col("review_date"))

    val userFeat = spark.table("v_user_features").select(
      col("user_id"), col("review_count"), col("avg_rating"), col("rating_variance"),
      col("low_rating_count"), col("high_rating_count"),
      col("first_timestamp"), col("last_timestamp"))

    // ---------- 时间间隔与突发 ----------
    val w = Window.partitionBy(col("user_id")).orderBy(col("timestamp"))
    val w24 = Window.partitionBy(col("user_id")).orderBy(col("timestamp"))
      .rangeBetween(-24L * 3600000L, 0L)
    val gaps = reviews
      .withColumn("prev_ts", lag(col("timestamp"), 1).over(w))
      .withColumn("gap_hours",
        when(col("prev_ts").isNull, lit(null).cast("double"))
          .otherwise((col("timestamp") - col("prev_ts")) / 3600000.0))
      .withColumn("n24", count(lit(1)).over(w24))
      .groupBy(col("user_id"))
      .agg(
        avg(col("gap_hours")).as("avg_interval_hours"),
        expr("percentile_approx(gap_hours, 0.5)").as("median_interval_hours"),
        max(col("gap_hours")).as("max_gap_hours"),
        sum(when(col("gap_hours").isNotNull && col("gap_hours") < 1.0, 1).otherwise(0)).as("short_interval_count"),
        max(col("n24")).as("max_reviews_in_24h"),
        countDistinct(col("parent_asin")).as("product_count"),
        count(lit(1)).as("n_reviews"),
        min(col("review_date")).as("first_review_date"),
        max(col("review_date")).as("last_review_date"))
      .na.fill(0.0)

    val base = userFeat.join(gaps, Seq("user_id"))
      .withColumn("span_days", greatest(
        (col("last_timestamp") - col("first_timestamp")) / 86400000.0, lit(0.0)))
      // 活跃跨度至少按 7 天计，避免同日 2 条评论得到 2.0 条/天的极端频率
      .withColumn("review_frequency",
        col("n_reviews") / greatest(col("span_days"), lit(7.0)))
      .withColumn("short_interval_ratio",
        col("short_interval_count") / greatest(col("n_reviews") - lit(1), lit(1)))
      .withColumn("max_24h_ratio",
        col("max_reviews_in_24h") / greatest(col("n_reviews"), lit(1)))
      .withColumn("high_rating_ratio", col("high_rating_count") / greatest(col("n_reviews"), lit(1)))
      .withColumn("low_rating_ratio", col("low_rating_count") / greatest(col("n_reviews"), lit(1)))

    // ---------- 分位数归一化：只在有足够样本的用户上估计 P5/P95 ----------
    val evalBase = base.filter(col("n_reviews") >= 3).cache()

    def pctScore(colName: String, src: DataFrame): org.apache.spark.sql.Column = {
      val q = src.stat.approxQuantile(colName, Array(0.05, 0.95), 0.01)
      val lo = q(0)
      val hi = q(1)
      val span = if (hi - lo <= 0) 1.0 else hi - lo
      greatest(least(((col(colName) - lit(lo)) / lit(span)).cast("double"), lit(1.0)), lit(0.0))
    }

    val fScore = pctScore("review_frequency", evalBase)
    val shortScore = pctScore("short_interval_ratio", evalBase)
    val concScore = pctScore("max_24h_ratio", evalBase)
    // 两路突发信号取较大值，避免 short_interval_count 与 max_reviews_in_24h 重复计分
    val bScore = greatest(shortScore, concScore)
    // 评分极端：星级偏离 3 的中点 × 评分不分散 × 样本阻尼（2 条全五星仅 0.2）
    val sampleDamp = least(col("n_reviews") / lit(10.0), lit(1.0))
    val pScore = least(
      (abs(col("avg_rating") - lit(3.0)) / lit(2.0)) *
        (lit(1.0) - least(col("rating_variance"), lit(1.0))) * sampleDamp,
      lit(1.0))
    // 活跃度用跨商品覆盖数（与频率解耦），仍为低权重辅助指标
    val aScore = pctScore("product_count", evalBase)

    val wF = 0.25; val wB = 0.35; val wP = 0.30; val wA = 0.10

    val scored = base
      .withColumn("frequency_score", round(fScore, 4))
      .withColumn("burst_score", round(bScore, 4))
      .withColumn("rating_pattern_score", round(pScore, 4))
      .withColumn("activity_score", round(aScore, 4))
      .withColumn("evidence_level",
        when(col("n_reviews") <= 2, lit("insufficient"))
          .when(col("n_reviews") <= 5, lit("low_confidence"))
          .when(col("n_reviews") <= 10, lit("preliminary"))
          .otherwise(lit("reliable")))
      .withColumn("confidence_weight",
        when(col("n_reviews") <= 2, lit(0.0))
          .when(col("n_reviews") <= 5, lit(0.5))
          .when(col("n_reviews") <= 10, lit(0.8))
          .otherwise(lit(1.0)))
      .withColumn("contrib_frequency", round(lit(wF) * fScore * col("confidence_weight"), 4))
      .withColumn("contrib_burst", round(lit(wB) * bScore * col("confidence_weight"), 4))
      .withColumn("contrib_rating_pattern", round(lit(wP) * pScore * col("confidence_weight"), 4))
      .withColumn("contrib_activity", round(lit(wA) * aScore * col("confidence_weight"), 4))
      .withColumn("raw_risk_score", round(
        lit(wF) * fScore + lit(wB) * bScore + lit(wP) * pScore + lit(wA) * aScore, 4))
      .withColumn("user_risk_score", round(
        lit(wF) * fScore * col("confidence_weight") +
          lit(wB) * bScore * col("confidence_weight") +
          lit(wP) * pScore * col("confidence_weight") +
          lit(wA) * aScore * col("confidence_weight"), 4))
      .withColumn("anomaly_reason",
        when(col("evidence_level") === "insufficient", lit("insufficient_samples"))
          .otherwise(concat_ws("|",
            when(col("burst_score") >= 0.70, lit("burst_reviews")),
            when(col("max_reviews_in_24h") >= 5, lit("high_24h_burst")),
            when(col("rating_pattern_score") >= 0.50, lit("extreme_rating_pattern")),
            when(col("frequency_score") >= 0.70, lit("high_frequency")),
            when(col("activity_score") >= 0.70, lit("wide_coverage")),
            when(col("user_risk_score") >= 0.60, lit("composite_high")))))
      .withColumn("rule_detail",
        concat_ws("；",
          concat(lit("24h集中="), col("max_reviews_in_24h"), lit("/"), col("n_reviews"),
            lit("("), round(col("max_24h_ratio") * lit(100), 0), lit("%)")),
          concat(lit("短间隔占比="), round(col("short_interval_ratio"), 2)),
          concat(lit("评分="), round(col("avg_rating"), 2), lit("星/方差"),
            round(col("rating_variance"), 2)),
          concat(lit("跨商品="), col("product_count")),
          concat(lit("样本置信权重="), col("confidence_weight"))))
      .withColumn("anomaly_level",
        when(col("evidence_level") === "insufficient", lit("insufficient"))
          .when(col("user_risk_score") >= 0.70, lit("high"))
          .when(col("user_risk_score") >= 0.55, lit("medium"))
          .when(col("user_risk_score") >= 0.40, lit("low"))
          .otherwise(lit("normal")))
      .select(
        col("user_id"), col("n_reviews").as("review_count"),
        round(col("avg_rating"), 4).as("avg_rating"),
        round(col("rating_variance"), 4).as("rating_variance"),
        col("product_count"),
        round(col("review_frequency"), 6).as("review_frequency"),
        col("short_interval_count"),
        round(col("short_interval_ratio"), 4).as("short_interval_ratio"),
        col("max_reviews_in_24h"),
        round(col("max_24h_ratio"), 4).as("max_24h_ratio"),
        round(col("median_interval_hours"), 3).as("median_interval_hours"),
        round(col("max_gap_hours"), 3).as("max_gap_hours"),
        round(col("span_days"), 2).as("span_days"),
        col("first_review_date"), col("last_review_date"),
        round(col("high_rating_ratio"), 6).as("high_rating_ratio"),
        round(col("low_rating_ratio"), 6).as("low_rating_ratio"),
        round(col("frequency_score"), 4).as("frequency_score"),
        round(col("burst_score"), 4).as("burst_score"),
        round(col("rating_pattern_score"), 4).as("rating_pattern_score"),
        round(col("activity_score"), 4).as("activity_score"),
        col("evidence_level"), col("confidence_weight"),
        col("contrib_frequency"), col("contrib_burst"),
        col("contrib_rating_pattern"), col("contrib_activity"),
        col("raw_risk_score"), col("user_risk_score"),
        col("anomaly_reason"), col("rule_detail"), col("anomaly_level"),
        lit(bid).as("batch_id"))

    JobUtils.saveAsHive(scored, "user_anomaly_results", bid)
    evalBase.unpersist()
    s"exp4 done: user_anomaly_results (sample-aware), batch=$bid"
  }

  def main(args: Array[String]): Unit = {
    val spark = LocalSpark.get("user-anomaly")
    try println(run(spark)) finally spark.stop()
  }
}
