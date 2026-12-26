package com.amazonreviews.config

import java.nio.file.{Files, Path}

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions.expr

/** 从挂载数据初始化原项目依赖的临时视图。 */
object LocalCatalog {

  private val AnalysisTables = Seq(
    "review_rating_statistics",
    "review_text_statistics",
    "user_statistics",
    "product_statistics",
    "review_time_statistics",
    "review_anomaly_results",
    "duplicate_review_pairs",
    "duplicate_review_groups",
    "user_anomaly_results",
    "graph_node_results",
    "graph_edge_results",
    "graph_community_results",
    "graph_node_community",
    "graph_risk_by_degree",
    "graph_risk_by_type",
    "graph_community_risk",
    "graph_mixed_products",
    "product_risk_results",
    "product_trend_predictions",
    "trend_feature_importance",
    "sentiment_model_metrics",
    "sentiment_predictions",
    "sentiment_mismatch_examples",
    "sentiment_feature_weights",
    "kmeans_k_evaluation",
    "kmeans_seed_stability",
    "kmeans_cluster_profile",
    "kmeans_model_metrics",
    "product_clusters",
    "kmeans_cluster_centers",
    "flink_alerts"
  )

  private def registerParquet(spark: SparkSession, name: String, path: Path): Unit = {
    if (!Files.exists(path)) {
      throw new IllegalStateException(s"缺少基础数据文件：$path")
    }
    spark.read.parquet(path.toUri.toString).createOrReplaceTempView(name)
  }

  private def registerTypedView(
      spark: SparkSession,
      name: String,
      sourceView: String,
      expressions: String*
  ): Unit = {
    var src = spark.table(sourceView)
    // 过滤 CSV 外部表可能混入的表头脏行（parent_asin='parent_asin' / user_id='\ufeffuser_id'）
    name match {
      case "v_product_features" | "v_daily_product_features" =>
        src = src.filter(org.apache.spark.sql.functions.length(org.apache.spark.sql.functions.col("parent_asin")) === 10)
      case "v_user_features" =>
        src = src.filter(!org.apache.spark.sql.functions.col("user_id").isin("\ufeffuser_id", "user_id"))
      case _ =>
    }
    src.select(expressions.map(expr): _*)
      .createOrReplaceTempView(name)
  }

  def initialize(spark: SparkSession, dataDir: Path, analysisDir: Path): Unit = {
    registerParquet(spark, "reviews", dataDir.resolve("reviews_clean.parquet"))
    registerParquet(
      spark,
      "review_text_features",
      dataDir.resolve("review_text_features.parquet")
    )
    registerParquet(spark, "products", dataDir.resolve("product_metadata.parquet"))
    registerParquet(
      spark,
      "user_product_edges",
      dataDir.resolve("user_product_edges.parquet")
    )

    // 商品图片（RAG 商品卡片用）：仅存在于采集 processed 目录，按候选路径注册
    Seq(
      dataDir.resolve("product_images.parquet"),
      dataDir.getParent.resolve("processed").resolve("product_images.parquet")
    ).find(p => Files.exists(p)).foreach { p =>
      spark.read.parquet(p.toUri.toString).createOrReplaceTempView("product_images")
    }

    val csvOptions = Map("header" -> "true", "inferSchema" -> "false")
    spark.read.options(csvOptions).csv(dataDir.resolve("product_features.csv").toUri.toString)
      .createOrReplaceTempView("product_features")
    spark.read.options(csvOptions).csv(dataDir.resolve("user_features.csv").toUri.toString)
      .createOrReplaceTempView("user_features")
    spark.read.options(csvOptions).csv(dataDir.resolve("daily_product_features.csv").toUri.toString)
      .createOrReplaceTempView("daily_product_features")

    registerTypedView(
      spark,
      "v_product_features",
      "product_features",
      "parent_asin as parent_asin",
      "cast(review_count as int) as review_count",
      "cast(avg_rating as double) as avg_rating",
      "cast(rating_variance as double) as rating_variance",
      "cast(low_rating_count as int) as low_rating_count",
      "cast(low_rating_ratio as double) as low_rating_ratio",
      "cast(high_rating_count as int) as high_rating_count",
      "cast(high_rating_ratio as double) as high_rating_ratio",
      "cast(verified_count as int) as verified_count",
      "cast(verified_purchase_ratio as double) as verified_purchase_ratio",
      "cast(first_timestamp as long) as first_timestamp",
      "cast(last_timestamp as long) as last_timestamp"
    )

    registerTypedView(
      spark,
      "v_user_features",
      "user_features",
      "user_id as user_id",
      "cast(review_count as int) as review_count",
      "cast(avg_rating as double) as avg_rating",
      "cast(rating_variance as double) as rating_variance",
      "cast(low_rating_count as int) as low_rating_count",
      "cast(high_rating_count as int) as high_rating_count",
      "cast(first_timestamp as long) as first_timestamp",
      "cast(last_timestamp as long) as last_timestamp"
    )

    registerTypedView(
      spark,
      "v_daily_product_features",
      "daily_product_features",
      "parent_asin as parent_asin",
      "review_date as review_date",
      "cast(review_count as int) as review_count",
      "cast(avg_rating as double) as avg_rating",
      "cast(low_rating_count as int) as low_rating_count",
      "cast(low_rating_ratio as double) as low_rating_ratio",
      "cast(high_rating_count as int) as high_rating_count",
      "cast(high_rating_ratio as double) as high_rating_ratio"
    )

    registerAnalysisTables(spark, analysisDir)
  }

  /** 恢复 data/analysis 下已产出的结果表为临时视图，使 IDEA 单独运行下游作业时可见上游表。 */
  def registerAnalysisTables(spark: SparkSession, analysisDir: Path): Unit = {
    AnalysisTables.foreach { table =>
      val path = analysisDir.resolve(table)
      if (Files.exists(path)) {
        spark.read.parquet(path.toUri.toString).createOrReplaceTempView(table)
      }
    }
  }
}
