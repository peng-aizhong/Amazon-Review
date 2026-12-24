package com.amazonreviews.spark

import org.apache.spark.ml.feature.VectorAssembler
import org.apache.spark.ml.regression.{LinearRegression, RandomForestRegressor}
import org.apache.spark.sql.{Row, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import scala.jdk.CollectionConverters._
import org.apache.spark.sql.expressions.Window

/**
 * 实验七：商品趋势预测（月度评论数）。
 *
 *  - 持续值基线：lag_1
 *  - 移动平均基线：前 3 个历史月均值
 *  - LinearRegression / RandomForestRegressor
 *  - 每商品按自身时间范围补齐月份、按时间顺序 7:3 划分
 *  - 仅使用历史特征；评价 MAE / RMSE / MAPE / WAPE / sMAPE
 */
object ProductTrendJob {

  case class FeatureImportance(
      model: String,
      feature: String,
      weight: Double,
      abs_weight: Double,
      direction: String,
      rank: Int
  )

  val FeatureCols: Seq[String] = Seq(
    "lag_1", "lag_2", "lag_3", "lag_6", "lag_12",
    "rolling_mean_3", "rolling_mean_6", "rolling_mean_12",
    "lag_growth_3", "lag_growth_6"
  )

  def run(spark: SparkSession): String = {
    spark.sql("USE amazon_reviews")
    val bid = JobUtils.batchId("exp7")
    import spark.implicits._

    val daily = spark.table("v_daily_product_features")
      .select(
        col("parent_asin"),
        col("review_date"),
        col("review_count").cast("double").as("review_count")
      )

    val monthly = daily
      .filter(col("review_date").isNotNull && length(col("review_date")) >= 7)
      .withColumn("month", substring(col("review_date"), 1, 7))
      .groupBy(col("parent_asin"), col("month"))
      .agg(sum(col("review_count")).as("monthly_review_count"))

    // 按商品自身最早～最晚月份补齐，避免为不存在的历史月份制造大量 0。
    val monthRange = monthly.select(col("month")).distinct().orderBy(col("month"))
      .collect().map(_.getString(0))
    val prodRange = monthly.groupBy(col("parent_asin"))
      .agg(min(col("month")).as("start_month"), max(col("month")).as("end_month"))
      .collect()
      .map(r => (r.getString(0), r.getString(1), r.getString(2)))
    JobUtils.log(s"[trend] products=${prodRange.length} global_months=${monthRange.length}")

    val fillRows = scala.collection.mutable.ArrayBuffer.empty[(String, String)]
    prodRange.foreach { case (asin, start, end) =>
      monthRange.filter(m => m >= start && m <= end)
        .foreach(m => fillRows += ((asin, m)))
    }
    val gridSchema = StructType(Seq(
      StructField("parent_asin", StringType), StructField("month", StringType)))
    val grid = spark.createDataFrame(
      fillRows.toSeq.map(r => Row(r._1, r._2)).asJava, gridSchema)
    val filled = grid.join(monthly, Seq("parent_asin", "month"), "left")
      .na.fill(0.0, Seq("monthly_review_count"))
      .withColumn("has_reviews", when(col("monthly_review_count") > 0, 1).otherwise(0))

    val eligible = filled.groupBy(col("parent_asin"))
      .agg(
        sum(col("monthly_review_count")).as("total_reviews"),
        sum(col("has_reviews")).as("active_months"),
        count(lit(1)).as("span_months"),
        avg(col("has_reviews")).as("coverage")
      )
      .filter(
        col("total_reviews") >= 100 &&
          col("span_months") >= 24 &&
          col("active_months") >= 12 &&
          col("coverage") >= 0.3
      )
      .select(col("parent_asin"))
    JobUtils.log(s"[trend] eligible products=${eligible.count()}")

    val series = filled.join(eligible, Seq("parent_asin"))
      .withColumn(
        "m_idx",
        row_number().over(Window.partitionBy("parent_asin").orderBy("month")) - 1
      )

    // 所有特征仅使用预测月之前的数据。
    val w = Window.partitionBy(col("parent_asin")).orderBy(col("m_idx"))
    val feat = series
      .withColumn("lag_1", lag(col("monthly_review_count"), 1).over(w))
      .withColumn("lag_2", lag(col("monthly_review_count"), 2).over(w))
      .withColumn("lag_3", lag(col("monthly_review_count"), 3).over(w))
      .withColumn("lag_6", lag(col("monthly_review_count"), 6).over(w))
      .withColumn("lag_12", lag(col("monthly_review_count"), 12).over(w))
      .withColumn("rolling_mean_3", avg(col("monthly_review_count")).over(w.rowsBetween(-3, -1)))
      .withColumn("rolling_mean_6", avg(col("monthly_review_count")).over(w.rowsBetween(-6, -1)))
      .withColumn("rolling_mean_12", avg(col("monthly_review_count")).over(w.rowsBetween(-12, -1)))
      .withColumn(
        "lag_growth_3",
        (col("lag_1") - col("rolling_mean_3")) / greatest(col("rolling_mean_3"), lit(1.0))
      )
      .withColumn(
        "lag_growth_6",
        (col("lag_1") - col("rolling_mean_6")) / greatest(col("rolling_mean_6"), lit(1.0))
      )
      .na.fill(0.0)
      .filter(col("m_idx") >= 12)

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
      .select(
        col("parent_asin"), col("month"), col("label"), col("features"),
        col("is_test"), col("m_idx"), col("lag_1"), col("rolling_mean_3")
      )

    val train = assembled.filter(!col("is_test")).cache()
    val test = assembled.filter(col("is_test")).cache()
    JobUtils.log(s"[trend] train=${train.count()} test=${test.count()}")

    val lr = new LinearRegression()
      .setLabelCol("label")
      .setFeaturesCol("features")
      .setMaxIter(50)
      .setRegParam(0.01)
    val lrModel = lr.fit(train)
    val lrPred = lrModel.transform(test)
      .select(
        col("parent_asin"), col("month"), col("label"),
        col("lag_1"), col("rolling_mean_3"),
        greatest(col("prediction"), lit(0.0)).as("predicted_linear")
      )

    val rf = new RandomForestRegressor()
      .setLabelCol("label")
      .setFeaturesCol("features")
      .setNumTrees(60)
      .setMaxDepth(10)
      .setSeed(42L)
    val rfModel = rf.fit(train)
    val rfPred = rfModel.transform(test)
      .select(
        col("parent_asin"), col("month"),
        greatest(col("prediction"), lit(0.0)).as("predicted_random_forest")
      )

    val preds = lrPred.join(rfPred, Seq("parent_asin", "month"))
      .withColumn("predicted_persistence", round(col("lag_1"), 3))
      .withColumn("predicted_moving_average", round(col("rolling_mean_3"), 3))
      .withColumn("predicted_linear", round(col("predicted_linear"), 3))
      .withColumn("predicted_random_forest", round(col("predicted_random_forest"), 3))

    def metrics(predCol: String): (Double, Double, Double, Double, Double) = {
      val d = preds.select(col("label"), col(predCol).as("p")).na.drop()
        .withColumn("ae", abs(col("label") - col("p")))
        .withColumn("se", pow(col("label") - col("p"), 2))
        .withColumn(
          "ape",
          when(col("label") =!= 0, abs(col("label") - col("p")) / abs(col("label")))
        )
        .withColumn(
          "sape",
          when((abs(col("label")) + abs(col("p"))) === 0, lit(0.0))
            .otherwise(
              lit(2.0) * abs(col("label") - col("p")) /
                (abs(col("label")) + abs(col("p")))
            )
        )
        .agg(
          avg("ae").as("mae"),
          avg("se").as("mse"),
          avg("ape").as("mape"),
          sum("ae").as("sum_ae"),
          sum("label").as("sum_label"),
          avg("sape").as("smape")
        ).first()
      val mae = d.getDouble(0)
      val rmse = math.sqrt(d.getDouble(1))
      val mape = if (d.isNullAt(2)) 0.0 else d.getDouble(2) * 100
      val wape = if (d.isNullAt(3) || d.getDouble(4) == 0) 0.0
        else d.getDouble(3) / d.getDouble(4) * 100
      val smape = if (d.isNullAt(5)) 0.0 else d.getDouble(5) * 100
      (mae, rmse, mape, wape, smape)
    }

    val (pMae, pRmse, pMape, pWape, pSmape) = metrics("predicted_persistence")
    val (mMae, mRmse, mMape, mWape, mSmape) = metrics("predicted_moving_average")
    val (lrMae, lrRmse, lrMape, lrWape, lrSmape) = metrics("predicted_linear")
    val (rfMae, rfRmse, rfMape, rfWape, rfSmape) = metrics("predicted_random_forest")

    def importanceRows(
        modelName: String,
        values: Array[Double],
        directional: Boolean
    ): Seq[FeatureImportance] =
      values.zip(FeatureCols).toSeq
        .sortBy { case (weight, _) => -math.abs(weight) }
        .zipWithIndex
        .map { case ((weight, feature), index) =>
          FeatureImportance(
            modelName,
            feature,
            BigDecimal(weight).setScale(6, BigDecimal.RoundingMode.HALF_UP).toDouble,
            BigDecimal(math.abs(weight)).setScale(6, BigDecimal.RoundingMode.HALF_UP).toDouble,
            if (!directional) "importance"
            else if (weight >= 0) "increases_prediction" else "decreases_prediction",
            index + 1
          )
        }

    // 显式 schema 构造（避免 Spark 4 下 Seq[case class].toDF() 的隐式编码器报 UnboundRowEncoder）
    val fiSchema = StructType(Seq(
      StructField("model", StringType), StructField("feature", StringType),
      StructField("weight", DoubleType), StructField("abs_weight", DoubleType),
      StructField("direction", StringType), StructField("rank", IntegerType)))
    val importanceSeq =
      importanceRows("linear_regression", lrModel.coefficients.toArray, directional = true) ++
        importanceRows("random_forest", rfModel.featureImportances.toArray, directional = false)
    val featureImportance = spark.createDataFrame(
      importanceSeq.map(f => Row(f.model, f.feature, f.weight, f.abs_weight, f.direction, f.rank)).asJava,
      fiSchema).withColumn("batch_id", lit(bid))
    JobUtils.saveAsHive(featureImportance, "trend_feature_importance", bid)

    // 使用最近 13 个月真实序列构造下一月特征。
    val lastMonthPerProd = feat.groupBy(col("parent_asin"))
      .agg(max(col("m_idx")).as("last_idx"), max(col("month")).as("last_month"))
    val histSeq = feat
      .withColumn(
        "rk",
        row_number().over(Window.partitionBy(col("parent_asin")).orderBy(col("m_idx").desc))
      )
      .filter(col("rk") <= 13)
      .groupBy(col("parent_asin"))
      .agg(
        sort_array(
          collect_list(struct(
            col("m_idx").as("mi"),
            col("monthly_review_count").as("yc")
          ))
        ).as("seq")
      )

    // 用 SQL 数组函数构造特征（原来用 Seq[Row] 参数的 UDF，在 Spark 4 下会触发
    // UnboundRowEncoder 绑定失败；纯表达式还避免了 Row→Scala 序列化开销）
    def ycAt(offset: Int) =
      coalesce(element_at(col("seq"), lit(offset)).getField("yc"), lit(0.0))
    val seqN = size(col("seq"))
    val lag1 = ycAt(-1); val lag2 = ycAt(-2); val lag3 = ycAt(-3)
    val lag6 = ycAt(-6); val lag12 = ycAt(-12)
    def meanAt(k: Int) =
      when(seqN >= k, (1 to k).map(i => ycAt(-i)).reduce(_ + _) / lit(k.toDouble))
        .otherwise(lit(0.0))
    val rm3 = meanAt(3); val rm6 = meanAt(6); val rm12 = meanAt(12)
    val g3 = (lag1 - rm3) / greatest(rm3, lit(1.0))
    val g6 = (lag1 - rm6) / greatest(rm6, lit(1.0))

    val futureFeat = histSeq
      .withColumn("f0", lag1).withColumn("f1", lag2).withColumn("f2", lag3)
      .withColumn("f3", lag6).withColumn("f4", lag12)
      .withColumn("f5", rm3).withColumn("f6", rm6).withColumn("f7", rm12)
      .withColumn("f8", g3).withColumn("f9", g6)
      .select(
        (Seq(col("parent_asin")) ++
          (0 until 10).map(i => col(s"f$i"))): _*
      )
    val futureAssembler = new VectorAssembler()
      .setInputCols((0 until 10).map(i => s"f$i").toArray)
      .setOutputCol("features")
    val futureReady = futureAssembler.transform(futureFeat)
      .join(
        lastMonthPerProd.select(col("parent_asin"), col("last_month")),
        Seq("parent_asin")
      )

    val futureLr = lrModel.transform(futureReady)
      .select(
        col("parent_asin"), col("last_month"), col("f0"), col("f5"),
        greatest(col("prediction"), lit(0.0)).as("predicted_linear")
      )
    val futureRf = rfModel.transform(futureReady)
      .select(
        col("parent_asin"), col("last_month"),
        greatest(col("prediction"), lit(0.0)).as("predicted_random_forest")
      )
    val futurePreds = futureLr.join(futureRf, Seq("parent_asin", "last_month"))
      .withColumn("target_month",
        when(
          col("last_month").rlike("^\\d{4}-\\d{2}$"),
          date_format(
            add_months(to_date(concat(col("last_month"), lit("-01")), "yyyy-MM-dd"), 1),
            "yyyy-MM"
          )
        ).otherwise(col("last_month")))
      .withColumn("predicted_persistence", round(col("f0"), 3))
      .withColumn("predicted_moving_average", round(col("f5"), 3))
      .withColumn("predicted_linear", round(col("predicted_linear"), 3))
      .withColumn("predicted_random_forest", round(col("predicted_random_forest"), 3))

    val metricValues = Seq(
      "mae_persistence" -> pMae,
      "rmse_persistence" -> pRmse,
      "mape_persistence" -> pMape,
      "wape_persistence" -> pWape,
      "smape_persistence" -> pSmape,
      "mae_moving_average" -> mMae,
      "rmse_moving_average" -> mRmse,
      "mape_moving_average" -> mMape,
      "wape_moving_average" -> mWape,
      "smape_moving_average" -> mSmape,
      "mae_linear" -> lrMae,
      "rmse_linear" -> lrRmse,
      "mape_linear" -> lrMape,
      "wape_linear" -> lrWape,
      "smape_linear" -> lrSmape,
      "mae_rf" -> rfMae,
      "rmse_rf" -> rfRmse,
      "mape_rf" -> rfMape,
      "wape_rf" -> rfWape,
      "smape_rf" -> rfSmape
    )
    def withMetrics(df: org.apache.spark.sql.DataFrame) =
      metricValues.foldLeft(df) { case (current, (name, value)) =>
        current.withColumn(name, lit(value))
      }

    val historicalOut = withMetrics(
      preds.withColumn("prediction_type", lit("historical_test"))
    ).withColumn("batch_id", lit(bid))
      .select(
        (Seq(
          col("parent_asin"),
          col("month").as("target_month"),
          col("label").as("actual_review_count"),
          col("predicted_persistence"),
          col("predicted_moving_average"),
          col("predicted_linear"),
          col("predicted_random_forest")
        ) ++ metricValues.map { case (name, _) => col(name) } ++
          Seq(col("prediction_type"), col("batch_id"))): _*
      )

    val futureOut = withMetrics(
      futurePreds.withColumn("prediction_type", lit("future_forecast"))
        .withColumn("actual_review_count", lit(null).cast("double"))
    ).withColumn("batch_id", lit(bid))
      .select(
        (Seq(
          col("parent_asin"),
          col("target_month"),
          col("actual_review_count"),
          col("predicted_persistence"),
          col("predicted_moving_average"),
          col("predicted_linear"),
          col("predicted_random_forest")
        ) ++ metricValues.map { case (name, _) => col(name) } ++
          Seq(col("prediction_type"), col("batch_id"))): _*
      )

    val out = historicalOut.unionByName(futureOut)
    JobUtils.saveAsHive(out, "product_trend_predictions", bid)
    f"exp7 done: persistence WAPE=$pWape%.2f%% | MA3 WAPE=$mWape%.2f%% | " +
      f"LR WAPE=$lrWape%.2f%% RMSE=$lrRmse%.3f | " +
      f"RF WAPE=$rfWape%.2f%% RMSE=$rfRmse%.3f | future rows=${futureOut.count()}"
  }

  def main(args: Array[String]): Unit = {
    val spark = LocalSpark.get("product-trend")
    try println(run(spark)) finally spark.stop()
  }
}
