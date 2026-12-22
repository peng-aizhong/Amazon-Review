package com.amazonreviews.spark

import org.apache.spark.ml.Pipeline
import org.apache.spark.ml.classification.{LogisticRegression, NaiveBayes}
import org.apache.spark.ml.evaluation.BinaryClassificationEvaluator
import org.apache.spark.ml.feature.{CountVectorizer, CountVectorizerModel, IDF, StopWordsRemover, Tokenizer}
import org.apache.spark.ml.functions.vector_to_array
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._

/**
 * Spark MLlib 评论情感分类。
 *
 * 标签定义：
 *  - 4—5 星：正面，label=1
 *  - 1—2 星：负面，label=0
 *  - 3 星：中性，本二分类实验排除
 *
 * 防泄漏：
 *  - 按 parent_asin 哈希分桶做 70/15/15 商品级隔离；
 *  - 同一商品不会跨训练、验证、测试集；
 *  - IDF 只在训练集拟合；
 *  - 模型选择只看验证集，测试集用于最终报告。
 */
object SentimentClassificationJob {

  case class FeatureWeight(
      term: String,
      coefficient: Double,
      abs_coefficient: Double,
      direction: String,
      direction_rank: Int,
      model_name: String
  )

  case class ModelMetrics(
      model: String,
      split: String,
      rows: Long,
      accuracy: Double,
      macro_f1: Double,
      precision_negative: Double,
      recall_negative: Double,
      precision_positive: Double,
      recall_positive: Double,
      roc_auc: Double,
      pr_auc: Double,
      tn: Long,
      fp: Long,
      fn: Long,
      tp: Long
  )

  private def safeDivide(numerator: Double, denominator: Double): Double =
    if (denominator == 0.0) 0.0 else numerator / denominator

  private def evaluate(
      modelName: String,
      split: String,
      predictions: DataFrame
  ): ModelMetrics = {
    val cached = predictions.select(col("label"), col("prediction"), col("probability")).cache()
    val rows = cached.count()

    val confusion = cached.groupBy("label", "prediction").count().collect()
      .map { row =>
        ((row.getDouble(0).toInt, row.getDouble(1).toInt), row.getLong(2))
      }
      .toMap

    def count(actual: Int, predicted: Int): Long =
      confusion.getOrElse((actual, predicted), 0L)

    val tn = count(0, 0)
    val fp = count(0, 1)
    val fn = count(1, 0)
    val tp = count(1, 1)
    val correct = tn + tp

    val precisionNeg = safeDivide(tn.toDouble, (tn + fn).toDouble)
    val recallNeg = safeDivide(tn.toDouble, (tn + fp).toDouble)
    val f1Neg = safeDivide(2 * precisionNeg * recallNeg, precisionNeg + recallNeg)

    val precisionPos = safeDivide(tp.toDouble, (tp + fp).toDouble)
    val recallPos = safeDivide(tp.toDouble, (tp + fn).toDouble)
    val f1Pos = safeDivide(2 * precisionPos * recallPos, precisionPos + recallPos)

    val rocEvaluator = new BinaryClassificationEvaluator()
      .setLabelCol("label")
      .setRawPredictionCol("probability")
      .setMetricName("areaUnderROC")
    val prEvaluator = new BinaryClassificationEvaluator()
      .setLabelCol("label")
      .setRawPredictionCol("probability")
      .setMetricName("areaUnderPR")

    val rocAuc = rocEvaluator.evaluate(cached)
    val prAuc = prEvaluator.evaluate(cached)

    cached.unpersist()

    ModelMetrics(
      model = modelName,
      split = split,
      rows = rows,
      accuracy = correct.toDouble / rows,
      macro_f1 = (f1Neg + f1Pos) / 2.0,
      precision_negative = precisionNeg,
      recall_negative = recallNeg,
      precision_positive = precisionPos,
      recall_positive = recallPos,
      roc_auc = rocAuc,
      pr_auc = prAuc,
      tn = tn,
      fp = fp,
      fn = fn,
      tp = tp
    )
  }

  private def rounded(metrics: ModelMetrics): ModelMetrics =
    metrics.copy(
      accuracy = BigDecimal(metrics.accuracy).setScale(6, BigDecimal.RoundingMode.HALF_UP).toDouble,
      macro_f1 = BigDecimal(metrics.macro_f1).setScale(6, BigDecimal.RoundingMode.HALF_UP).toDouble,
      precision_negative = BigDecimal(metrics.precision_negative).setScale(6, BigDecimal.RoundingMode.HALF_UP).toDouble,
      recall_negative = BigDecimal(metrics.recall_negative).setScale(6, BigDecimal.RoundingMode.HALF_UP).toDouble,
      precision_positive = BigDecimal(metrics.precision_positive).setScale(6, BigDecimal.RoundingMode.HALF_UP).toDouble,
      recall_positive = BigDecimal(metrics.recall_positive).setScale(6, BigDecimal.RoundingMode.HALF_UP).toDouble,
      roc_auc = BigDecimal(metrics.roc_auc).setScale(6, BigDecimal.RoundingMode.HALF_UP).toDouble,
      pr_auc = BigDecimal(metrics.pr_auc).setScale(6, BigDecimal.RoundingMode.HALF_UP).toDouble
    )

  def run(spark: SparkSession): String = {
    spark.sql("USE amazon_reviews")
    val bid = JobUtils.batchId("exp-sentiment")
    import spark.implicits._

    val source = spark.table("reviews")
      .filter(col("rating").isin(1.0, 2.0, 4.0, 5.0))
      .select(
        col("user_id"),
        col("parent_asin"),
        col("rating"),
        col("title"),
        col("text"),
        col("review_date")
      )
      .withColumn("content",
        trim(concat_ws(" ",
          coalesce(col("title"), lit("")),
          coalesce(col("text"), lit(""))
        )))
      .filter(length(col("content")) >= 20)
      .withColumn("label", when(col("rating") >= 4.0, lit(1.0)).otherwise(lit(0.0)))

    // 商品级确定性隔离：同一 parent_asin 只进入一个 split。
    val withSplit = source
      .withColumn(
        "split_bucket",
        pmod(
          conv(substring(sha2(col("parent_asin"), 256), 1, 8), 16, 10).cast("long"),
          lit(100L)
        )
      )
      .withColumn(
        "split",
        when(col("split_bucket") < 70, lit("train"))
          .when(col("split_bucket") < 85, lit("validation"))
          .otherwise(lit("test"))
      )
      .cache()

    val splitCounts = withSplit.groupBy("split", "label").count().collect()
      .map(r => (r.getString(0), r.getDouble(1).toInt, r.getLong(2))).toSeq
    splitCounts.foreach { case (split, label, count) =>
      JobUtils.log(s"[sentiment] $split label=$label rows=$count")
    }

    val train = withSplit.filter(col("split") === "train")
    val validation = withSplit.filter(col("split") === "validation")
    val test = withSplit.filter(col("split") === "test")

    val trainClassCounts = train.groupBy("label").count().collect()
      .map(r => (r.getDouble(0).toInt, r.getLong(1))).toMap
    val negativeCount = trainClassCounts.getOrElse(0, 0L).toDouble
    val positiveCount = trainClassCounts.getOrElse(1, 0L).toDouble
    require(negativeCount > 0 && positiveCount > 0, "训练集必须同时包含正负两类")
    val totalTrain = negativeCount + positiveCount
    val negativeWeight = totalTrain / (2.0 * negativeCount)
    val positiveWeight = totalTrain / (2.0 * positiveCount)

    val weightedTrain = train.withColumn(
      "class_weight",
      when(col("label") === 0.0, lit(negativeWeight)).otherwise(lit(positiveWeight))
    )
    val weightedValidation = validation.withColumn(
      "class_weight",
      when(col("label") === 0.0, lit(negativeWeight)).otherwise(lit(positiveWeight))
    )

    val tokenizer = new Tokenizer()
      .setInputCol("content")
      .setOutputCol("tokens")
    val stopWords = new StopWordsRemover()
      .setInputCol("tokens")
      .setOutputCol("filtered")
    val vectorizer = new CountVectorizer()
      .setInputCol("filtered")
      .setOutputCol("term_counts")
      .setVocabSize(16384)
      .setMinDF(3.0)
    val idf = new IDF()
      .setInputCol("term_counts")
      .setOutputCol("features")
      .setMinDocFreq(1)

    val featurePipeline = new Pipeline()
      .setStages(Array(tokenizer, stopWords, vectorizer, idf))
    JobUtils.log("[sentiment] fitting tokenizer/TF-IDF on training split only")
    val featureModel = featurePipeline.fit(weightedTrain)

    val trainFeatures = featureModel.transform(weightedTrain)
      .select(col("label"), col("class_weight"), col("features"))
      .cache()
    val validationFeatures = featureModel.transform(weightedValidation)
      .select(col("label"), col("class_weight"), col("features"))
      .cache()
    val testFeatures = featureModel.transform(test).cache()

    JobUtils.log(
      s"[sentiment] train=${trainFeatures.count()} validation=${validationFeatures.count()} test=${testFeatures.count()}"
    )

    val logistic = new LogisticRegression()
      .setLabelCol("label")
      .setFeaturesCol("features")
      .setWeightCol("class_weight")
      .setMaxIter(30)
      .setRegParam(0.01)
      .setElasticNetParam(0.0)
    val naiveBayes = new NaiveBayes()
      .setLabelCol("label")
      .setFeaturesCol("features")
      .setWeightCol("class_weight")
      .setSmoothing(1.0)

    JobUtils.log("[sentiment] training LogisticRegression")
    val lrModel = logistic.fit(trainFeatures)
    JobUtils.log("[sentiment] training NaiveBayes")
    val nbModel = naiveBayes.fit(trainFeatures)

    val lrValidationPred = lrModel.transform(validationFeatures).cache()
    val nbValidationPred = nbModel.transform(validationFeatures).cache()
    val lrValidationMetrics =
      rounded(evaluate("logistic_regression", "validation", lrValidationPred))
    val nbValidationMetrics =
      rounded(evaluate("naive_bayes", "validation", nbValidationPred))

    val bestModelName =
      if (lrValidationMetrics.macro_f1 >= nbValidationMetrics.macro_f1)
        "logistic_regression"
      else "naive_bayes"
    JobUtils.log(
      s"[sentiment] selected=$bestModelName by validation Macro-F1 " +
        s"LR=${lrValidationMetrics.macro_f1} NB=${nbValidationMetrics.macro_f1}"
    )

    val lrTestPred = lrModel.transform(testFeatures).cache()
    val nbTestPred = nbModel.transform(testFeatures).cache()
    val lrTestMetrics = rounded(evaluate("logistic_regression", "test", lrTestPred))
    val nbTestMetrics = rounded(evaluate("naive_bayes", "test", nbTestPred))

    val metrics = Seq(
      lrValidationMetrics,
      nbValidationMetrics,
      lrTestMetrics,
      nbTestMetrics
    ).toDF()
      .withColumn("batch_id", lit(bid))
    JobUtils.saveAsHive(metrics, "sentiment_model_metrics", bid)

    // 逻辑回归系数与词表一一对应，可直接解释每个词对正面类别的推动方向。
    val vectorizerModel =
      featureModel.stages(2).asInstanceOf[CountVectorizerModel]
    val vocabulary = vectorizerModel.vocabulary
    val scoredTerms = vocabulary.zip(lrModel.coefficients.toArray).toSeq
      .sortBy { case (_, coefficient) => -math.abs(coefficient) }

    def rankedWeights(
        direction: String,
        terms: Seq[(String, Double)]
    ): Seq[FeatureWeight] =
      terms.take(60).zipWithIndex.map { case ((term, coefficient), index) =>
        FeatureWeight(
          term = term,
          coefficient = BigDecimal(coefficient)
            .setScale(6, BigDecimal.RoundingMode.HALF_UP).toDouble,
          abs_coefficient = BigDecimal(math.abs(coefficient))
            .setScale(6, BigDecimal.RoundingMode.HALF_UP).toDouble,
          direction = direction,
          direction_rank = index + 1,
          model_name = "logistic_regression"
        )
      }

    val featureWeights = (
      rankedWeights(
        "positive",
        scoredTerms.filter { case (_, coefficient) => coefficient >= 0 }
      ) ++
        rankedWeights(
          "negative",
          scoredTerms.filter { case (_, coefficient) => coefficient < 0 }
        )
    ).toDF().withColumn("batch_id", lit(bid))
    JobUtils.saveAsHive(featureWeights, "sentiment_feature_weights", bid)

    val bestTestPred =
      if (bestModelName == "logistic_regression") lrTestPred else nbTestPred

    val probabilityPositive =
      element_at(vector_to_array(col("probability")), lit(2)).cast("double")
    val predictions = bestTestPred
      .select(
        col("user_id"),
        col("parent_asin"),
        col("rating"),
        col("label").as("actual_label"),
        col("prediction").as("predicted_label"),
        col("title"),
        col("text"),
        col("review_date"),
        round(probabilityPositive, 6).as("positive_probability")
      )
      .withColumn(
        "actual_sentiment",
        when(col("actual_label") === 1.0, lit("positive")).otherwise(lit("negative"))
      )
      .withColumn(
        "predicted_sentiment",
        when(col("predicted_label") === 1.0, lit("positive")).otherwise(lit("negative"))
      )
      .withColumn(
        "mismatch",
        col("actual_label") =!= col("predicted_label")
      )
      .withColumn(
        "confidence",
        round(abs(col("positive_probability") - lit(0.5)) * lit(2.0), 6)
      )
      .withColumn("model_name", lit(bestModelName))
      .withColumn("batch_id", lit(bid))
      .cache()
    JobUtils.saveAsHive(predictions, "sentiment_predictions", bid)

    val mismatches = predictions
      .filter(col("mismatch"))
      .select(
        col("user_id"),
        col("parent_asin"),
        col("rating"),
        col("actual_sentiment"),
        col("predicted_sentiment"),
        col("positive_probability"),
        col("confidence"),
        col("review_date"),
        col("title"),
        substring(col("text"), 1, 1000).as("text_preview"),
        col("model_name")
      )
      .orderBy(desc("confidence"))
      .limit(200)
    JobUtils.saveAsHive(mismatches, "sentiment_mismatch_examples", bid)

    predictions.unpersist()
    validationFeatures.unpersist()
    trainFeatures.unpersist()
    lrValidationPred.unpersist()
    nbValidationPred.unpersist()
    lrTestPred.unpersist()
    nbTestPred.unpersist()
    withSplit.unpersist()

    f"exp-sentiment done: selected=$bestModelName | " +
      f"LR test Macro-F1=${lrTestMetrics.macro_f1}%.3f | " +
      f"NB test Macro-F1=${nbTestMetrics.macro_f1}%.3f"
  }

  def main(args: Array[String]): Unit = {
    val spark = LocalSpark.get("sentiment-classification")
    try println(run(spark)) finally spark.stop()
  }
}
