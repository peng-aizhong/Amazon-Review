package com.amazonreviews.spark

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

/**
 * 把已保存的商品分群结果转换为标准化簇中心解释。
 *
 * StandardScaler 对每个特征做 (x-mean)/std，因此簇中心等价于该簇内
 * 标准化特征的平均值。这里直接从 product_clusters 重算，避免重复训练 KMeans。
 */
object ModelExplainabilityJob {

  def run(spark: SparkSession): String = {
    spark.sql("USE amazon_reviews")
    val bid = JobUtils.batchId("exp-explain")

    val featureCols = ProductKMeansJob.FeatureCols
    val rawClusters = spark.table("product_clusters")
      .withColumn("log_review_count", log1p(col("review_count").cast("double")))
      .withColumn("log_avg_text_length", log1p(col("avg_text_length").cast("double")))

    val clusters = rawClusters
      .select(
        col("cluster_id").cast("int").as("cluster_id") +:
          featureCols.map(name => col(name).cast("double").as(name)): _*
      )

    val featureStructs = featureCols.map { name =>
      struct(
        lit(name).as("feature"),
        col(name).as("value")
      )
    }

    val longRows = clusters
      .select(
        col("cluster_id"),
        explode(array(featureStructs: _*)).as("kv")
      )
      .select(
        col("cluster_id"),
        col("kv.feature").as("feature"),
        col("kv.value").as("value")
      )

    // 注意：这里用全局总体标准差（stddev_pop）重算标准化中心，
    // 与 KMeans 训练时 Spark MLlib StandardScaler 的参数可能存在细微差异，
    // 页面展示值应视为近似解释，不是训练时精确使用的标准化中心。
    val globalStats = longRows
      .groupBy(col("feature"))
      .agg(
        avg(col("value")).as("global_mean"),
        stddev_pop(col("value")).as("global_std")
      )

    val clusterMeans = longRows
      .groupBy(col("cluster_id"), col("feature"))
      .agg(avg(col("value")).as("cluster_mean"))

    val labels = spark.table("kmeans_cluster_profile")
      .select(
        col("cluster_id").cast("int").as("cluster_id"),
        col("cluster_label")
      )

    val centers = clusterMeans
      .join(globalStats, Seq("feature"), "inner")
      .join(labels, Seq("cluster_id"), "left")
      .withColumn(
        "standardized_center",
        when(
          col("global_std").isNull || col("global_std") === 0.0,
          lit(0.0)
        ).otherwise(
          (col("cluster_mean") - col("global_mean")) / col("global_std")
        )
      )
      .withColumn(
        "abs_center",
        abs(col("standardized_center"))
      )
      .withColumn(
        "direction",
        when(col("standardized_center") > 0, lit("higher_than_average"))
          .when(col("standardized_center") < 0, lit("lower_than_average"))
          .otherwise(lit("near_average"))
      )
      .withColumn("batch_id", lit(bid))
      .select(
        col("cluster_id"),
        col("cluster_label"),
        col("feature"),
        round(col("standardized_center"), 6).as("standardized_center"),
        round(col("abs_center"), 6).as("abs_center"),
        col("direction"),
        col("batch_id")
      )
      .orderBy(col("cluster_id"), desc("abs_center"))

    JobUtils.saveAsHive(centers, "kmeans_cluster_centers", bid)
    s"exp-explain done: cluster_feature_rows=${centers.count()}"
  }

  def main(args: Array[String]): Unit = {
    val spark = LocalSpark.get("model-explainability")
    try println(run(spark)) finally spark.stop()
  }
}
