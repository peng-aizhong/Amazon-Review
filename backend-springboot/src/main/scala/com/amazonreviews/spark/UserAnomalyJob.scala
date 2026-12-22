package com.amazonreviews.spark

import org.apache.spark.sql.{SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window

/**
 * 实验四：用户异常行为分析。
 *
 *  UserRisk = w1*FrequencyScore + w2*BurstScore + w3*RatingPatternScore + w4*ActivityScore
 *  初始等权重 0.25，输出 user_anomaly_results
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

    // 时间间隔与突发
    val w = Window.partitionBy(col("user_id")).orderBy(col("timestamp"))
    // 真 24h 滑动窗口：每条之前 24h（含自身）的评论数，取用户最大值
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
        // 首条没有间隔，不计入短间隔统计
        sum(when(col("gap_hours").isNotNull && col("gap_hours") < 1.0, 1).otherwise(0)).as("short_interval_count"),
        max(col("n24")).as("max_reviews_in_24h"),
        countDistinct(col("parent_asin")).as("product_count"),
        count(lit(1)).as("n_reviews"))
      .na.fill(0.0)

    val base = userFeat.join(gaps, Seq("user_id"))
      .withColumn("review_frequency",
        col("n_reviews") / greatest((col("last_timestamp") - col("first_timestamp")) / 86400000.0, lit(1.0)))
      .withColumn("high_rating_ratio", col("high_rating_count") / greatest(col("n_reviews"), lit(1)))
      .withColumn("low_rating_ratio", col("low_rating_count") / greatest(col("n_reviews"), lit(1)))

    // 四维分数 0-1
    def pctScore(colName: String): org.apache.spark.sql.Column = {
      val q = base.stat.approxQuantile(colName, Array(0.05, 0.5, 0.95), 0.01)
      val (lo, _, hi) = (q(0), q(1), q(2))
      val span = if (hi - lo == 0) 1.0 else hi - lo
      // clamp 到 [0,1]，避免低于 P5 得负分
      greatest(least(((col(colName) - lo) / span).cast("double"), lit(1.0)), lit(0.0))
    }

    val freqScore = least(pctScore("review_frequency"), lit(1.0))
    val burstScore = least(pctScore("short_interval_count") * 0.5 + pctScore("max_reviews_in_24h") * 0.5, lit(1.0))
    // 评分习惯：方差小但极端（全 1 星或全 5 星）也异常
    val ratingPattern = least(
      abs(col("avg_rating") - 3.0) / 2.0 * (lit(1.0) - least(col("rating_variance"), lit(1.0))),
      lit(1.0))
    // 活跃度作为低权重辅助指标（10%），不单独构成风险
    val activityScore = least(pctScore("product_count") * 0.5 + pctScore("n_reviews") * 0.5, lit(1.0))

    val scored = base
      .withColumn("frequency_score", freqScore)
      .withColumn("burst_score", burstScore)
      .withColumn("rating_pattern_score", ratingPattern)
      .withColumn("activity_score", activityScore)
      .withColumn("user_risk_score", round(
        lit(0.25) * col("frequency_score") +
          lit(0.35) * col("burst_score") +
          lit(0.30) * col("rating_pattern_score") +
          lit(0.10) * col("activity_score"), 4))
      .withColumn("anomaly_reason",
        concat_ws("|",
          when(col("burst_score") > 0.7, lit("burst_reviews")),
          when(col("rating_pattern_score") > 0.7, lit("extreme_rating_pattern")),
          when(col("frequency_score") > 0.7, lit("high_frequency")),
          when(col("max_reviews_in_24h") >= 5, lit("high_24h_burst")),
          when(col("user_risk_score") > 0.6, lit("composite_high"))))
      .withColumn("anomaly_level", when(col("user_risk_score") >= 0.7, lit("high"))
        .when(col("user_risk_score") >= 0.55, lit("medium"))
        .when(col("user_risk_score") >= 0.4, lit("low"))
        .otherwise(lit("normal")))
      .select(
        col("user_id"), col("n_reviews").as("review_count"),
        round(col("avg_rating"), 4).as("avg_rating"),
        round(col("rating_variance"), 4).as("rating_variance"),
        col("product_count"),
        round(col("review_frequency"), 6).as("review_frequency"),
        col("short_interval_count"),
        col("max_reviews_in_24h"),
        round(col("median_interval_hours"), 3).as("median_interval_hours"),
        round(col("high_rating_ratio"), 6).as("high_rating_ratio"),
        round(col("low_rating_ratio"), 6).as("low_rating_ratio"),
        round(col("frequency_score"), 4).as("frequency_score"),
        round(col("burst_score"), 4).as("burst_score"),
        round(col("rating_pattern_score"), 4).as("rating_pattern_score"),
        round(col("activity_score"), 4).as("activity_score"),
        col("user_risk_score"), col("anomaly_reason"), col("anomaly_level"),
        lit(bid).as("batch_id"))

    JobUtils.saveAsHive(scored, "user_anomaly_results", bid)
    s"exp4 done: user_anomaly_results, batch=$bid"
  }

  def main(args: Array[String]): Unit = {
    val spark = LocalSpark.get("user-anomaly")
    try println(run(spark)) finally spark.stop()
  }
}
