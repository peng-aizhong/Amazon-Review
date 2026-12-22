package com.amazonreviews.spark

import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._
import org.apache.spark.sql.SparkSession

/**
 * 实验一：评论统计特征分析（Scala + Spark SQL/DataFrame）。
 *
 *  任务一 评分统计 → review_rating_statistics
 *  任务二 文本统计 → review_text_statistics
 *  任务三 用户统计 → user_statistics
 *  任务四 商品统计 → product_statistics
 *  任务五 时间统计 → review_time_statistics
 *
 * 输入：reviews / review_text_features / v_product_features / v_user_features / v_daily_product_features
 * 运行：IDE Run main，或 POST /api/jobs/run?job=review_stats
 */
object ReviewStatsJob {

  /** 评分等级：低≤2，中2<x<4，高≥4 */
  val RatingBucket = """CASE
    |  WHEN rating <= 2 THEN 'low'
    |  WHEN rating < 4 THEN 'mid'
    |  ELSE 'high' END""".stripMargin

  def run(spark: SparkSession): String = {
    spark.sql("USE amazon_reviews")
    val bid = JobUtils.batchId("exp1")
    import spark.implicits._

    val reviews = spark.table("reviews")
      .withColumn("rating_bucket", expr(RatingBucket))
      .withColumn("year", year(to_date($"review_date")))
      .withColumn("month", date_format(to_date($"review_date"), "yyyy-MM"))

    // ---------- 任务一：评分统计（按商品 × 评分段 + 全局汇总） ----------
    val globalRating = reviews.agg(
      count(lit(1)).as("total_reviews"),
      avg($"rating").as("avg_rating"),
      round(avg(when($"rating" <= 2, 1).otherwise(0)), 6).as("low_rating_ratio"),
      round(avg(when($"rating" >= 4, 1).otherwise(0)), 6).as("high_rating_ratio")
    ).withColumn("scope", lit("all"))

    // ratio = 各区间评论数 / 全部评论数（sum 窗口，不是分组行数）
    val ratingDist = reviews.groupBy($"rating_bucket")
      .agg(count(lit(1)).as("review_count"))
      .withColumn("ratio", $"review_count" / sum($"review_count").over())
      .withColumn("scope", lit("all"))

    val productRating = reviews.groupBy($"parent_asin")
      .agg(
        count(lit(1)).as("review_count"),
        round(avg($"rating"), 4).as("avg_rating"),
        round(avg(when($"rating" <= 2, 1).otherwise(0)), 6).as("low_rating_ratio"),
        round(avg(when($"rating" >= 4, 1).otherwise(0)), 6).as("high_rating_ratio"),
        round(variance($"rating"), 4).as("rating_variance")
      )
      .withColumn("scope", lit("product"))

    // 统一 schema 落表
    val ratingSchema = Seq("scope", "rating_bucket", "review_count", "ratio",
      "avg_rating", "low_rating_ratio", "high_rating_ratio", "rating_variance", "parent_asin")
    val ratingOut = ratingDist.select($"scope", $"rating_bucket", $"review_count", $"ratio",
        lit(null).cast("double").as("avg_rating"),
        lit(null).cast("double").as("low_rating_ratio"),
        lit(null).cast("double").as("high_rating_ratio"),
        lit(null).cast("double").as("rating_variance"),
        lit(null).cast("string").as("parent_asin"))
      .union(globalRating.select($"scope", lit("all").as("rating_bucket"),
        col("total_reviews").cast("bigint").as("review_count"),
        lit(null).cast("double").as("ratio"),
        $"avg_rating", $"low_rating_ratio", $"high_rating_ratio",
        lit(null).cast("double").as("rating_variance"), lit(null).cast("string").as("parent_asin")))
      .union(productRating.select($"scope", lit("all").as("rating_bucket"),
        $"review_count", lit(null).cast("double").as("ratio"),
        $"avg_rating", $"low_rating_ratio", $"high_rating_ratio",
        $"rating_variance", $"parent_asin"))
      .select(ratingSchema.map(col): _*)
    JobUtils.saveAsHive(ratingOut, "review_rating_statistics", bid)

    // ---------- 任务二：文本统计 ----------
    val textStats = spark.table("review_text_features").agg(
      count(lit(1)).as("n"),
      round(avg($"text_length"), 2).as("text_length_mean"),
      round(expr("percentile_approx(text_length, 0.5)"), 2).as("text_length_median"),
      round(stddev($"text_length"), 2).as("text_length_std"),
      min($"text_length").as("text_length_min"), max($"text_length").as("text_length_max"),
      round(expr("percentile_approx(text_length, 0.25)"), 2).as("text_length_p25"),
      round(expr("percentile_approx(text_length, 0.75)"), 2).as("text_length_p75"),
      round(avg($"title_length"), 2).as("title_length_mean"),
      round(avg($"exclamation_count"), 3).as("exclamation_mean"),
      round(avg($"question_count"), 3).as("question_mean"),
      round(avg($"uppercase_ratio"), 5).as("uppercase_ratio_mean")
    ).withColumn("batch_id", lit(bid))

    // 文本长度 × 评分（箱线图数据：分位数）
    val textByRating = spark.table("review_text_features")
      .join(spark.table("reviews")
        .select($"user_id", $"parent_asin", $"timestamp", $"rating"), Seq("user_id", "parent_asin", "timestamp"))
      .groupBy(round($"rating", 0).as("rating"))
      .agg(
        count(lit(1)).as("review_count"),
        round(avg($"text_length"), 2).as("text_length_mean"),
        round(expr("percentile_approx(text_length, 0.25)"), 2).as("text_length_p25"),
        round(expr("percentile_approx(text_length, 0.5)"), 2).as("text_length_p50"),
        round(expr("percentile_approx(text_length, 0.75)"), 2).as("text_length_p75"),
        round(expr("percentile_approx(text_length, 0.95)"), 2).as("text_length_p95")
      ).withColumn("batch_id", lit(bid))

    val textOut = textStats.select(lit("all").as("scope"), lit(null).cast("double").as("rating"),
        col("n").as("review_count"),
        col("text_length_mean"), col("text_length_median"), col("text_length_std"),
        col("text_length_min"), col("text_length_max"), col("text_length_p25"), col("text_length_p75"),
        col("title_length_mean"), col("exclamation_mean"), col("question_mean"), col("uppercase_ratio_mean"),
        lit(null).cast("double").as("text_length_p50"), lit(null).cast("double").as("text_length_p95"),
        col("batch_id"))
      .union(textByRating.select(lit("by_rating").as("scope"), $"rating",
        $"review_count",
        $"text_length_mean".cast("double"), lit(null).cast("double"), lit(null).cast("double"),
        lit(null).cast("bigint"), lit(null).cast("bigint"),
        $"text_length_p25", $"text_length_p75",
        lit(null).cast("double"), lit(null).cast("double"), lit(null).cast("double"), lit(null).cast("double"),
        $"text_length_p50", $"text_length_p95", col("batch_id")))
    JobUtils.saveAsHive(textOut, "review_text_statistics", bid)

    // ---------- 任务三：用户统计 ----------
    val userFeat = spark.table("v_user_features")
    val userReviews = reviews.groupBy($"user_id").agg(
      count(lit(1)).as("n"),
      min($"timestamp").as("first_ts"), max($"timestamp").as("last_ts"),
      countDistinct($"parent_asin").as("product_count")
    )
    val userOut = userFeat.join(userReviews, Seq("user_id"))
      .select(
        $"user_id",
        $"n".as("review_count"),
        round($"avg_rating", 4).as("avg_rating"),
        round($"rating_variance", 4).as("rating_variance"),
        round($"high_rating_count" / $"n", 6).as("high_rating_ratio"),
        round($"low_rating_count" / $"n", 6).as("low_rating_ratio"),
        $"product_count",
        round(($"last_ts" - $"first_ts") / 86400000.0, 2).as("activity_span_days"),
        lit(bid).as("batch_id"))
    JobUtils.saveAsHive(userOut, "user_statistics", bid)

    // ---------- 任务四：商品统计 ----------
    val prodFeat = spark.table("v_product_features")
    val prodOut = prodFeat
      .withColumn("review_rank", rank().over(Window.orderBy(desc("review_count"))))
      .withColumn("rating_rank_asc", rank().over(Window.orderBy(asc("avg_rating"))))
      .select(
        $"parent_asin",
        $"review_count",
        round($"avg_rating", 4).as("avg_rating"),
        round($"rating_variance", 4).as("rating_variance"),
        round($"low_rating_ratio", 6).as("low_rating_ratio"),
        round($"high_rating_ratio", 6).as("high_rating_ratio"),
        round($"verified_purchase_ratio", 6).as("verified_purchase_ratio"),
        $"review_rank",
        $"rating_rank_asc",
        lit(bid).as("batch_id"))
    JobUtils.saveAsHive(prodOut, "product_statistics", bid)

    // ---------- 任务五：时间统计 ----------
    val yearly = reviews.groupBy($"year")
      .agg(count(lit(1)).as("review_count"),
        round(avg($"rating"), 4).as("avg_rating"),
        round(avg(when($"rating" <= 2, 1).otherwise(0)), 6).as("low_rating_ratio"))
      .withColumn("granularity", lit("year"))
      .withColumn("period", $"year".cast("string"))

    val monthly = reviews.groupBy($"month")
      .agg(count(lit(1)).as("review_count"),
        round(avg($"rating"), 4).as("avg_rating"),
        round(avg(when($"rating" <= 2, 1).otherwise(0)), 6).as("low_rating_ratio"))
      .withColumn("granularity", lit("month"))
      .withColumn("period", $"month")

    val dailyActive = reviews.groupBy($"review_date")
      .agg(count(lit(1)).as("review_count"))
      // 仅活跃（有评论）日期的日均评论数，非自然日
      .agg(avg("review_count").as("avg_active_day_reviews"),
        max("review_count").as("max_active_day_reviews"),
        min("review_count").as("min_active_day_reviews"))
      .select(lit("daily").as("granularity"), lit("activity").as("period"),
        lit(null).cast("bigint").as("review_count"),
        lit(null).cast("double").as("avg_rating"),
        lit(null).cast("double").as("low_rating_ratio"),
        $"avg_active_day_reviews", $"max_active_day_reviews", $"min_active_day_reviews")

    val timeOut = yearly.select($"granularity", $"period", $"review_count", $"avg_rating", $"low_rating_ratio",
        lit(null).cast("double").as("avg_active_day_reviews"),
        lit(null).cast("bigint").as("max_active_day_reviews"),
        lit(null).cast("bigint").as("min_active_day_reviews"))
      .union(monthly.select($"granularity", $"period", $"review_count", $"avg_rating", $"low_rating_ratio",
        lit(null).cast("double"), lit(null).cast("bigint"), lit(null).cast("bigint")))
      .union(dailyActive)
      .withColumn("batch_id", lit(bid))
    JobUtils.saveAsHive(timeOut, "review_time_statistics", bid)

    s"exp1 done: 5 tables, batch=$bid"
  }

  def main(args: Array[String]): Unit = {
    val spark = LocalSpark.get("review-stats")
    try println(run(spark)) finally spark.stop()
  }
}
