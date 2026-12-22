package com.amazonreviews.spark

import org.apache.spark.ml.feature.VectorAssembler
import org.apache.spark.ml.regression.{LinearRegression, RandomForestRegressor}
import org.apache.spark.sql.{Row, SparkSession}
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

    // 按商品自身最早～最晚月份补齐（不是全局月份网格）
    val monthRange = monthly.select(col("month")).distinct().orderBy(col("month"))
      .collect().map(_.getString(0))
    val prodRange = monthly.groupBy(col("parent_asin"))
      .agg(min(col("month")).as("start_month"), max(col("month")).as("end_month"))
      .collect()
      .map(r => (r.getString(0), r.getString(1), r.getString(2)))
    JobUtils.log(s"[trend] products=${prodRange.length} global_months=${monthRange.length}")

    val fillRows = scala.collection.mutable.ArrayBuffer.empty[(String, String)]
    prodRange.foreach { case (asin, s, e) =>
      val months = monthRange.filter(m => m >= s && m <= e)
      months.foreach(m => fillRows += ((asin, m)))
    }
    val grid = spark.createDataset(fillRows.toSeq).toDF("parent_asin", "month")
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

    // ---------- lag / rolling / growth 特征（全部只用历史，避免目标泄漏） ----------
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
      // 增长率只用过去月份（lag_1 与 rolling），不得用当月真实值
      .withColumn("review_growth_3",
        (col("lag_1") - col("rolling_mean_3")) / greatest(col("rolling_mean_3"), lit(1.0)))
      .withColumn("review_growth_6",
        (col("lag_1") - col("rolling_mean_6")) / greatest(col("rolling_mean_6"), lit(1.0)))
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

    def metrics(predCol: String): (Double, Double, Option[Double]) = {
      val d = preds.select(col("label"), col(predCol).as("p")).na.drop()
        .withColumn("ae", abs(col("label") - col("p")))
        .withColumn("se", pow(col("label") - col("p"), 2))
        .withColumn("ape", when(col("label") > 0, abs(col("label") - col("p")) / col("label")))
        .agg(avg("ae").as("mae"), avg("se").as("mse"),
          avg(when(col("label") > 0, col("ape"))).as("mape")).first()
      val mae = d.getDouble(0)
      val rmse = math.sqrt(d.getDouble(1))
      // 真实值为 0 的月份不参与 MAPE；若全为 0 则不可计算
      val mape = if (d.isNullAt(2)) None else Some(d.getDouble(2) * 100)
      (mae, rmse, mape)
    }
    val (lrMae, lrRmse, lrMapeOpt) = metrics("predicted_linear")
    val (rfMae, rfRmse, rfMapeOpt) = metrics("predicted_random_forest")
    val lrMapeStr = lrMapeOpt.map(m => f"$m%.2f").getOrElse("NaN")
    val rfMapeStr = rfMapeOpt.map(m => f"$m%.2f").getOrElse("NaN")
    val lrMape = lrMapeOpt.getOrElse(Double.NaN)
    val rfMape = rfMapeOpt.getOrElse(Double.NaN)

    // ---------- 下一月份预测：用最近 13 个月真实序列重算特征 ----------
    // 训练行 t 的特征来自 t 之前；预测 t+1 也必须用「y(t) 及之前」构造，不能错位搬 lag 列
    val lastMonthPerProd = feat.groupBy(col("parent_asin"))
      .agg(max(col("m_idx")).as("last_idx"), max(col("month")).as("last_month"))

    val histSeq = feat
      .withColumn("rk", row_number().over(
        Window.partitionBy(col("parent_asin")).orderBy(col("m_idx").desc)))
      .filter(col("rk") <= 13)
      .groupBy(col("parent_asin"))
      .agg(sort_array(collect_list(struct(
        col("m_idx").as("mi"), col("monthly_review_count").as("yc")))).as("seq"))

    val futureFeatUdf = udf { (seq: Seq[Row]) =>
      val ys = seq.map(_.getAs[Double]("yc")).toArray
      val n = ys.length
      def at(k: Int): Double = if (k >= 0 && k < n) ys(k) else 0.0
      val lag1 = at(n - 1)
      val lag2 = at(n - 2)
      val lag3 = at(n - 3)
      val lag6 = at(n - 6)
      val lag12 = at(n - 12)
      val rm3 = if (n >= 3) ys.slice(n - 3, n).sum / 3.0 else 0.0
      val rm6 = if (n >= 6) ys.slice(n - 6, n).sum / 6.0 else 0.0
      val rm12 = if (n >= 12) ys.slice(n - 12, n).sum / 12.0 else 0.0
      val g3 = (lag1 - rm3) / math.max(rm3, 1.0)
      val g6 = (lag1 - rm6) / math.max(rm6, 1.0)
      Seq(lag1, lag2, lag3, lag6, lag12, rm3, rm6, rm12, g3, g6).map(_.toDouble)
    }

    val futureFeat = histSeq
      .withColumn("feats", futureFeatUdf(col("seq")))
      .select(col("parent_asin"),
        col("feats").getItem(0).as("f0"), col("feats").getItem(1).as("f1"),
        col("feats").getItem(2).as("f2"), col("feats").getItem(3).as("f3"),
        col("feats").getItem(4).as("f4"), col("feats").getItem(5).as("f5"),
        col("feats").getItem(6).as("f6"), col("feats").getItem(7).as("f7"),
        col("feats").getItem(8).as("f8"), col("feats").getItem(9).as("f9"))

    val futureAssembler = new VectorAssembler()
      .setInputCols(Array("f0","f1","f2","f3","f4","f5","f6","f7","f8","f9"))
      .setOutputCol("features")
    val futureReady = futureAssembler.transform(futureFeat)
      .join(lastMonthPerProd.select(col("parent_asin"), col("last_month")), Seq("parent_asin"))

    val futureLr = lrModel.transform(futureReady)
      .select(col("parent_asin"), col("last_month"),
        col("prediction").as("predicted_linear"))
    val futureRf = rfModel.transform(futureReady)
      .select(col("parent_asin"), col("last_month"),
        col("prediction").as("predicted_random_forest"))

    val futurePreds = futureLr.join(futureRf, Seq("parent_asin", "last_month"))
      .withColumn("predicted_linear", greatest(round(col("predicted_linear"), 3), lit(0.0)))
      .withColumn("predicted_random_forest", greatest(round(col("predicted_random_forest"), 3), lit(0.0)))
      // 安全计算下一月：格式不是 YYYY-MM 则回退 last_month
      .withColumn("target_month",
        when(col("last_month").rlike("^\\d{4}-\\d{2}$"),
          date_format(add_months(to_date(concat(col("last_month"), lit("-01")), "yyyy-MM-dd"), 1), "yyyy-MM"))
          .otherwise(col("last_month")))

    val historicalOut = preds
      .withColumn("prediction_type", lit("historical_test"))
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
        lit(null).cast("double").as("mae_linear"), // 明细行不重复整表指标
        lit(null).cast("double").as("rmse_linear"),
        lit(lrMape).as("mape_linear"),
        lit(null).cast("double").as("mae_rf"),
        lit(null).cast("double").as("rmse_rf"),
        lit(rfMape).as("mape_rf"),
        col("prediction_type"), col("batch_id"))

    val futureOut = futurePreds
      .withColumn("prediction_type", lit("future_forecast"))
      .withColumn("actual_review_count", lit(null).cast("double"))
      .withColumn("mae_linear", lit(lrMae))
      .withColumn("rmse_linear", lit(lrRmse))
      .withColumn("mape_linear", lit(lrMape))
      .withColumn("mae_rf", lit(rfMae))
      .withColumn("rmse_rf", lit(rfRmse))
      .withColumn("mape_rf", lit(rfMape))
      .withColumn("batch_id", lit(bid))
      .select(col("parent_asin"), col("target_month"), col("actual_review_count"),
        col("predicted_linear"), col("predicted_random_forest"),
        col("mae_linear"), col("rmse_linear"), col("mape_linear"),
        col("mae_rf"), col("rmse_rf"), col("mape_rf"),
        col("prediction_type"), col("batch_id"))

    val out = historicalOut.unionByName(futureOut)

    JobUtils.saveAsHive(out, "product_trend_predictions", bid)
    f"exp7 done: LR MAE=$lrMae%.3f RMSE=$lrRmse%.3f MAPE=$lrMapeStr%% | RF MAE=$rfMae%.3f RMSE=$rfRmse%.3f MAPE=$rfMapeStr%% | future rows=${futureOut.count()}"
  }

  def main(args: Array[String]): Unit = {
    val spark = LocalSpark.get("product-trend")
    try println(run(spark)) finally spark.stop()
  }
}
