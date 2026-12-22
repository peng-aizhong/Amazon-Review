package com.amazonreviews.spark

import org.apache.spark.ml.Pipeline
import org.apache.spark.ml.clustering.KMeans
import org.apache.spark.ml.evaluation.ClusteringEvaluator
import org.apache.spark.ml.feature.{StandardScaler, VectorAssembler}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

/**
 * Spark MLlib 商品 KMeans 分群。
 *
 * 仅使用可解释的评论统计特征，不把当前存在口径争议的异常分数作为聚类输入。
 * 商品门槛：评论数不少于 10。
 * 在 K=3..7 中用轮廓系数选择 K，并使用多个随机种子检查所选 K 的稳定性。
 */
object ProductKMeansJob {

  val FeatureCols: Seq[String] = Seq(
    "log_review_count",
    "avg_rating",
    "rating_variance",
    "low_rating_ratio",
    "high_rating_ratio",
    "verified_purchase_ratio",
    "helpful_positive_rate",
    "log_avg_text_length",
    "daily_concentration"
  )

  private def roundColumns(columns: Seq[String], digits: Int = 4) =
    columns.map(name => round(col(name).cast("double"), digits).as(s"center_$name"))

  def run(spark: SparkSession): String = {
    spark.sql("USE amazon_reviews")
    val bid = JobUtils.batchId("exp-kmeans")
    import spark.implicits._

    val products = spark.table("v_product_features")
      .select(
        col("parent_asin"),
        col("review_count").cast("int"),
        col("avg_rating").cast("double"),
        col("rating_variance").cast("double"),
        col("low_rating_ratio").cast("double"),
        col("high_rating_ratio").cast("double"),
        col("verified_purchase_ratio").cast("double")
      )
      .filter(col("parent_asin").isNotNull && col("review_count") >= 10)

    val reviewBehaviour = spark.table("reviews")
      .groupBy(col("parent_asin"))
      .agg(
        avg(
          when(col("helpful_vote") > 0, lit(1.0)).otherwise(lit(0.0))
        ).as("helpful_positive_rate"),
        avg(length(coalesce(col("text"), lit(""))).cast("double"))
          .as("avg_text_length")
      )

    val dailyBehaviour = spark.table("v_daily_product_features")
      .groupBy(col("parent_asin"))
      .agg(
        max(col("review_count").cast("double")).as("max_daily_reviews")
      )

    val metadata = spark.table("products")
      .select(
        col("parent_asin"),
        col("title"),
        col("main_category")
      )

    val base = products
      .join(reviewBehaviour, Seq("parent_asin"), "inner")
      .join(dailyBehaviour, Seq("parent_asin"), "left")
      .join(metadata, Seq("parent_asin"), "left")
      .na.fill(0.0, Seq("max_daily_reviews", "helpful_positive_rate", "avg_text_length"))
      .withColumn("log_review_count", log1p(col("review_count").cast("double")))
      .withColumn("log_avg_text_length", log1p(col("avg_text_length")))
      .withColumn(
        "daily_concentration",
        col("max_daily_reviews") / greatest(col("review_count").cast("double"), lit(1.0))
      )
      .na.drop(FeatureCols)
      .cache()

    val productCount = base.count()
    JobUtils.log(s"[kmeans] clustered products=$productCount features=${FeatureCols.size}")

    val assembler = new VectorAssembler()
      .setInputCols(FeatureCols.toArray)
      .setOutputCol("raw_features")
    val scaler = new StandardScaler()
      .setInputCol("raw_features")
      .setOutputCol("features")
      .setWithMean(true)
      .setWithStd(true)
    val preparation = new Pipeline()
      .setStages(Array(assembler, scaler))
      .fit(base)
    val prepared = preparation.transform(base).cache()

    val evaluator = new ClusteringEvaluator()
      .setFeaturesCol("features")
      .setPredictionCol("prediction")
      .setMetricName("silhouette")

    val kResults = (3 to 7).map { k =>
      val model = new KMeans()
        .setK(k)
        .setSeed(42L)
        .setMaxIter(50)
        .setTol(1e-4)
        .fit(prepared)
      val predictions = model.transform(prepared)
      val silhouette = evaluator.evaluate(predictions)
      predictions.unpersist()
      (k, silhouette, model.summary.trainingCost, model.summary.numIter, model)
    }

    val kEvaluation = kResults.map { case (k, silhouette, cost, iterations, _) =>
      (k, silhouette, cost, iterations)
    }.toDF("k", "silhouette", "training_cost", "iterations")
      .withColumn("batch_id", lit(bid))
    JobUtils.saveAsHive(kEvaluation, "kmeans_k_evaluation", bid)

    val best = kResults.maxBy(_._2)
    val selectedK = best._1
    val selectedSeed = 42L
    JobUtils.log(
      f"[kmeans] selected K=$selectedK silhouette=${best._2}%.4f cost=${best._3}%.4f"
    )

    val seedResults = Seq(42L, 43L, 44L).map { seed =>
      val model =
        if (seed == 42L) best._5
        else new KMeans()
          .setK(selectedK)
          .setSeed(seed)
          .setMaxIter(50)
          .setTol(1e-4)
          .fit(prepared)
      val pred = model.transform(prepared)
      val silhouette = evaluator.evaluate(pred)
      pred.unpersist()
      (seed, silhouette, model.summary.trainingCost, model.summary.numIter)
    }
    val seedStability = seedResults.toDF(
      "seed", "silhouette", "training_cost", "iterations"
    ).withColumn("selected_k", lit(selectedK))
      .withColumn("batch_id", lit(bid))
    JobUtils.saveAsHive(seedStability, "kmeans_seed_stability", bid)

    val bestModel = best._5
    val predictions = bestModel.transform(prepared).cache()

    val rawProfiles = predictions
      .groupBy(col("prediction").as("cluster_id"))
      .agg(
        count(lit(1)).as("product_count"),
        round(avg(col("review_count").cast("double")), 3).as("avg_review_count"),
        round(avg(col("avg_rating")), 4).as("avg_rating"),
        round(avg(col("rating_variance")), 4).as("avg_rating_variance"),
        round(avg(col("low_rating_ratio")), 4).as("avg_low_rating_ratio"),
        round(avg(col("high_rating_ratio")), 4).as("avg_high_rating_ratio"),
        round(avg(col("verified_purchase_ratio")), 4).as("avg_verified_purchase_ratio"),
        round(avg(col("helpful_positive_rate")), 4).as("avg_helpful_positive_rate"),
        round(avg(col("avg_text_length")), 2).as("avg_text_length"),
        round(avg(col("daily_concentration")), 4).as("avg_daily_concentration")
      )
      .orderBy(col("cluster_id"))

    // 用相对排序给聚类一个直观名称；名称只用于解释，不改变 cluster_id。
    val profileRows = rawProfiles.collect()
    val highRiskId = profileRows.maxBy { r =>
      r.getAs[Double]("avg_low_rating_ratio") * 3.0 +
        (5.0 - r.getAs[Double]("avg_rating")) / 5.0 +
        r.getAs[Double]("avg_rating_variance") +
        (1.0 - r.getAs[Double]("avg_verified_purchase_ratio"))
    }.getAs[Int]("cluster_id")
    val highQualityId = profileRows.maxBy { r =>
      r.getAs[Double]("avg_rating") +
        r.getAs[Double]("avg_verified_purchase_ratio") -
        r.getAs[Double]("avg_low_rating_ratio")
    }.getAs[Int]("cluster_id")
    val highVolumeId = profileRows.maxBy(
      _.getAs[Double]("avg_review_count")
    ).getAs[Int]("cluster_id")
    val highEngagementId = profileRows.maxBy { r =>
      r.getAs[Double]("avg_helpful_positive_rate") +
        math.log1p(r.getAs[Double]("avg_text_length"))
    }.getAs[Int]("cluster_id")

    var labels = Map.empty[Int, String]
    // 标签为基于簇画像启发式命名（解释性名称），不是 KMeans 自动识别的真实质量/风险类别
    labels += highRiskId -> "高负面反馈群"
    if (!labels.contains(highQualityId)) labels += highQualityId -> "高口碑稳定群"
    if (!labels.contains(highVolumeId)) labels += highVolumeId -> "高评论规模群"
    if (!labels.contains(highEngagementId)) labels += highEngagementId -> "长文本高互动群"
    profileRows.foreach { row =>
      val id = row.getAs[Int]("cluster_id")
      if (!labels.contains(id)) labels += id -> "常规均衡群"
    }

    val labelDf = labels.toSeq.toDF("cluster_id", "cluster_label")
    val labelByPrediction = labelDf
      .withColumnRenamed("cluster_id", "prediction")

    val profiles = rawProfiles
      .join(labelDf, Seq("cluster_id"), "left")
      .withColumn("batch_id", lit(bid))
      .withColumn("label_basis", lit("heuristic_from_cluster_profile"))
      .select(
        col("cluster_id"),
        col("cluster_label"),
        col("label_basis"),
        col("product_count"),
        col("avg_review_count"),
        col("avg_rating"),
        col("avg_rating_variance"),
        col("avg_low_rating_ratio"),
        col("avg_high_rating_ratio"),
        col("avg_verified_purchase_ratio"),
        col("avg_helpful_positive_rate"),
        col("avg_text_length"),
        col("avg_daily_concentration"),
        col("batch_id")
      )
    JobUtils.saveAsHive(profiles, "kmeans_cluster_profile", bid)

    val productOutput = predictions
      .join(labelByPrediction, Seq("prediction"), "left")
      .select(
        col("parent_asin"),
        col("title").as("product_title"),
        col("main_category"),
        col("prediction").as("cluster_id"),
        col("cluster_label"),
        col("review_count"),
        col("avg_rating"),
        col("rating_variance"),
        col("low_rating_ratio"),
        col("high_rating_ratio"),
        col("verified_purchase_ratio"),
        col("helpful_positive_rate"),
        round(col("avg_text_length"), 2).as("avg_text_length"),
        round(col("daily_concentration"), 4).as("daily_concentration"),
        lit(selectedSeed).as("seed"),
        lit(bid).as("batch_id")
      )
    JobUtils.saveAsHive(productOutput, "product_clusters", bid)

    val modelMetrics = Seq((
      selectedK,
      selectedSeed,
      best._2,
      best._3,
      best._4,
      productCount,
      FeatureCols.size
    )).toDF(
      "selected_k", "selected_seed", "silhouette", "training_cost",
      "iterations", "product_count", "feature_count"
    ).withColumn("batch_id", lit(bid))
    JobUtils.saveAsHive(modelMetrics, "kmeans_model_metrics", bid)

    predictions.unpersist()
    prepared.unpersist()
    base.unpersist()

    f"exp-kmeans done: products=$productCount K=$selectedK silhouette=${best._2}%.4f"
  }

  def main(args: Array[String]): Unit = {
    val spark = LocalSpark.get("product-kmeans")
    try println(run(spark)) finally spark.stop()
  }
}
