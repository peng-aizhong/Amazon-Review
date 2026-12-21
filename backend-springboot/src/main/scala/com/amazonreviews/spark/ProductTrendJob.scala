package com.amazonreviews.spark

import org.apache.spark.ml.feature.VectorAssembler
import org.apache.spark.ml.regression.{LinearRegression, RandomForestRegressor}
import org.apache.spark.sql.{SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window

/**
 * 实验七：商品趋势预测（月度评论数）。
 *
 *  模型一 LinearRegression（基线）
 *  模型二 RandomForestRegressor（非线性）
 *  按商品自身时间顺序划分，不随机打乱；评价 MAE / RMSE / MAPE。
 *  输出 product_trend_predictions
 */
object ProductTrendJob {

  val FeatureCols = Seq("lag_1", "lag_2", "lag_3", "lag_6", "lag_12",
    "rolling_mean_3", "rolling_mean_6", "rolling_mean_12",
    "review_growth_3", "review_growth_6")

  def run(spark: SparkSession): String = {
    spark.sql("USE amazon_reviews")
    val bid = JobUtils.batchId("exp7")
    import spark.implicits._

    val daily = spark.table("v_daily_product_features")
      .select(col("parent_asin"), col("review_date"), col("review_count").cast("double").as("review_count"))

    // ---------- 月度聚合 + 补齐 ----------
    val monthly = daily
      .filter(col("review_date").isNotNull && length(col("review_date")) >= 7)
      .withColumn("month", substring(col("review_date"), 1, 7))
      .groupBy(col("parent_asin"), col("month"))
      .agg(sum(col("review_count")).as("monthly_review_count"))

    val monthRange = monthly.select(col("month")).distinct().orderBy(col("month"))
      .collect().map(_.getString(0))
    val prodList = monthly.select(col("parent_asin")).distinct().collect().map(_.getString(0))
    JobUtils.log(s"[trend] products=${prodList.length} months=${monthRange.length}")

    // 稀疏商品月度序列（用 explode 完整月份网格）
    val monthsDf = spark.createDataset(monthRange.toSeq).toDF("month")
    val prodsDf = spark.createDataset(prodList.toSeq).toDF("parent_asin")
    val grid = prodsDf.crossJoin(monthsDf)
    val filled = grid.join(monthly, Seq("parent_asin", "month"), "left")
      .na.fill(0.0, Seq("monthly_review_count"))
      .withColumn("has_reviews", when(col("monthly_review_count") > 0, 1).otherwise(0))

    // ---------- 筛选商品（放宽：≥100 条，≥24 月，≥12 活跃月） ----------
    val eligible = filled.groupBy(col("parent_asin"))
      .agg(
        sum(col("monthly_review_count")).as("total_reviews"),
        sum(col("has_reviews")).as("active_months"),
        count(lit(1)).as("span_months"),
        avg(col("has_reviews")).as("coverage"))
      .filter(col("total_reviews") >= 100 && col("span_months") >= 24 &&
        col("active_months") >= 12 && col("coverage") >= 0.3)
      .select(col("parent_asin"))
    JobUtils.log(s"[trend] eligible products=${eligible.count()}")

    val series = filled.join(eligible, Seq("parent_asin"))
      .withColumn("m_idx", row_number().over(Window.partitionBy("parent_asin").orderBy("month")) - 1)

    // ---------- lag / rolling / growth 特征 ----------
    val w = Window.partitionBy(col("parent_asin")).orderBy(col("m_idx"))
    val feat = series
      .withColumn("lag_1", lag(col("monthly_review_count"), 1).over(w))
      .withColumn("lag_2", lag(col("monthly_review_count"), 2).over(w))
      .withColumn("lag_3", lag(col("monthly_review_count"), 3).over(w))
      .withColumn("lag_6", lag(col("monthly_review_count"), 6).over(w))
      .withColumn("lag_12", lag(col("monthly_review_count"), 12).over(w))
      .withColumn("rolling_mean_3", avg(col("monthly_review_count"))
        .over(w.rowsBetween(-3, -1)))
      .withColumn("rolling_mean_6", avg(col("monthly_review_count"))
        .over(w.rowsBetween(-6, -1)))
      .withColumn("rolling_mean_12", avg(col("monthly_review_count"))
        .over(w.rowsBetween(-12, -1)))
      .withColumn("review_growth_3",
        (col("monthly_review_count") - col("rolling_mean_3")) / greatest(col("rolling_mean_3"), lit(1.0)))
      .withColumn("review_growth_6",
        (col("monthly_review_count") - col("rolling_mean_6")) / greatest(col("rolling_mean_6"), lit(1.0)))
      .na.fill(0.0)
      .filter(col("m_idx") >= 12) // 需要足够历史

    // ---------- 按商品时间顺序 70/30 划分 ----------
    val w2 = Window.partitionBy(col("parent_asin")).orderBy(col("m_idx"))
    val totalPerProd = count(lit(1)).over(Window.partitionBy("parent_asin"))
    val labeled = feat
      .withColumn("row_i", row_number().over(w2))
      .withColumn("n_rows", totalPerProd)
      .withColumn("label", col("monthly_review_count"))
      .withColumn("is_test", col("row_i") > floor(col("n_rows") * 0.7))

    val assembler = new VectorAssembler()
      .setInputCols(FeatureCols.toArray)
      .setOutputCol("features")

    val assembled = assembler.transform(labeled)
      .select(col("parent_asin"), col("month"), col("label"), col("features"), col("is_test"),
        col("m_idx"))

    val train = assembled.filter(!col("is_test")).cache()
    val test = assembled.filter(col("is_test")).cache()
    JobUtils.log(s"[trend] train=${train.count()} test=${test.count()}")

    // ---------- 模型一 LinearRegression ----------
    val lr = new LinearRegression()
      .setLabelCol("label").setFeaturesCol("features")
      .setMaxIter(50).setRegParam(0.01)
    val lrModel = lr.fit(train)
    val lrPred = lrModel.transform(test)
      .select(col("parent_asin"), col("month"), col("label"),
        col("prediction").as("predicted_linear"))

    // ---------- 模型二 RandomForest ----------
    val rf = new RandomForestRegressor()
      .setLabelCol("label").setFeaturesCol("features")
      .setNumTrees(60).setMaxDepth(10).setSeed(42L)
    val rfModel = rf.fit(train)
    val rfPred = rfModel.transform(test)
      .select(col("parent_asin"), col("month"),
        col("prediction").as("predicted_random_forest"))

    val preds = lrPred.join(rfPred, Seq("parent_asin", "month"))
      .withColumn("predicted_linear", round(col("predicted_linear"), 3))
      .withColumn("predicted_random_forest", round(col("predicted_random_forest"), 3))

    def metrics(predCol: String): (Double, Double, Double) = {
      val d = preds.select(col("label"), col(predCol).as("p")).na.drop()
        .withColumn("ae", abs(col("label") - col("p")))
        .withColumn("se", pow(col("label") - col("p"), 2))
        .withColumn("ape", when(col("label") !== 0, abs(col("label") - col("p")) / col("label")))
        .agg(avg("ae").as("mae"), avg("se").as("mse"), avg("ape").as("mape")).first()
      val mae = d.getDouble(0)
      val rmse = math.sqrt(d.getDouble(1))
      val mape = if (d.isNullAt(2)) 0.0 else d.getDouble(2) * 100
      (mae, rmse, mape)
    }
    val (lrMae, lrRmse, lrMape) = metrics("predicted_linear")
    val (rfMae, rfRmse, rfMape) = metrics("predicted_random_forest")

    val out = preds
      .withColumn("mae_linear", lit(lrMae))
      .withColumn("rmse_linear", lit(lrRmse))
      .withColumn("mape_linear", lit(lrMape))
      .withColumn("mae_rf", lit(rfMae))
      .withColumn("rmse_rf", lit(rfRmse))
      .withColumn("mape_rf", lit(rfMape))
      .withColumn("batch_id", lit(bid))
      .select(col("parent_asin"), col("month").as("target_month"),
        col("label").as("actual_review_count"),
        col("predicted_linear"), col("predicted_random_forest"),
        col("mae_linear"), col("rmse_linear"), col("mape_linear"),
        col("mae_rf"), col("rmse_rf"), col("mape_rf"),
        col("batch_id"))

    JobUtils.saveAsHive(out, "product_trend_predictions", bid)
    f"exp7 done: LR MAE=$lrMae%.3f RMSE=$lrRmse%.3f MAPE=$lrMape%.2f%% | RF MAE=$rfMae%.3f RMSE=$rfRmse%.3f MAPE=$rfMape%.2f%%"
  }

  def main(args: Array[String]): Unit = {
    val spark = LocalSpark.get("product-trend")
    try println(run(spark)) finally spark.stop()
  }
}
