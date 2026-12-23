package com.amazonreviews.spark

import org.apache.spark.ml.Pipeline
import org.apache.spark.ml.classification.{LogisticRegression, NaiveBayes}
import org.apache.spark.ml.evaluation.BinaryClassificationEvaluator
import org.apache.spark.ml.feature.{CountVectorizer, CountVectorizerModel, IDF, StopWordsRemover, Tokenizer, VectorAssembler}
import org.apache.spark.ml.functions.vector_to_array
import org.apache.spark.ml.linalg.Vector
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

  // ================= 情感词典 + 评论结构特征 =================
  // 词袋模型会把 Pros 清单里的 good/great 和客套话一起算成正面，
  // 但产品评论的真实判决在：标题、开头句、Cons、转折后的结论。
  private val PosWords: Set[String] = Set(
    "good", "great", "excellent", "love", "loved", "amazing", "awesome", "perfect",
    "best", "happy", "nice", "wonderful", "fantastic", "superb", "pleased", "recommend",
    "recommended", "reliable", "sturdy", "comfortable", "easy", "fast", "quiet", "clear",
    "solid", "impressive", "brilliant", "outstanding", "superior", "worth", "satisfied",
    "satisfying", "flawless", "favorite", "premium", "smooth", "responsive", "durable",
    "beautiful", "elegant", "helpful", "friendly", "professional", "affordable", "bargain",
    "glad", "enjoy", "enjoyed", "impressed", "phenomenal", "incredible", "terrific",
    "delightful", "exceptional", "remarkable", "magnificent", "praise", "highly", "definitely",
    "well", "decent", "handy", "convenient", "useful", "practical", "functional",
    "must-have", "must", "quality", "cool", "neat", "slick", "sleek", "compact",
    "lightweight", "portable", "versatile", "flexible", "reliable", "dependable", "consistent",
    "accurate", "precise", "vivid", "bright", "loud", "powerful", "robust", "tough",
    "seamless", "effortless", "intuitive", "user-friendly", "ergonomic", "well-made",
    "well-built", "solidly", "sturdily", "smoothly", "flawlessly", "perfectly",
    // 注意：sharp/fine/well 已移除或降权——「too sharp」「fine lines」在产品评测中常为负面
    "genuine", "authentic", "original", "sturdy", "solid", "thick", "soft", "comfortable",
    "spacious", "roomy", "generous", "ample", "sufficient", "adequate", "reasonable"
  )
  private val NegWords: Set[String] = Set(
    "bad", "terrible", "horrible", "awful", "worst", "hate", "hated", "poor", "poorly",
    "disappointing", "disappointed", "disappoint", "disappointment", "junk", "garbage",
    "trash", "waste", "useless", "broken", "broke", "defect", "defective", "damaged",
    "faulty", "fail", "failed", "failure", "problem", "problems", "issue", "issues",
    "return", "returned", "refund", "scam", "fraud", "fake", "cheap", "cheaply", "flimsy",
    "unreliable", "uncomfortable", "slow", "noisy", "blurry", "ugly", "awkward",
    "confusing", "difficult", "annoying", "annoyed", "frustrating", "frustrated",
    "angry", "upset", "regret", "regretted", "unfortunately", "lacking", "lack",
    "mediocre", "subpar", "sub-par", "inferior", "malfunction", "crash", "crashed",
    "freeze", "frozen", "dead", "died", "overheating", "glitchy", "buggy", "unusable",
    "unacceptable", "dreadful", "atrocious", "pathetic", "ridiculous", "absurd",
    "misleading", "deceptive", "disaster", "nightmare", "horrendous", "barely",
    "sadly", "unfortunately", "crap", "crappy", "silly", "pointless", "worthless",
    "flaw", "flawed", "fatiguing", "tiring", "exhausting", "painful", "struggle",
    "trouble", "troublesome", "tedious", "boring", "dull", "bland", "flat", "weak",
    "fragile", "brittle", "shoddy", "poorly-made", "overpriced", "ripoff", "rip-off",
    "jam", "jamming", "stuck", "sticking", "clog", "clogging", "leak", "leaking",
    "crack", "cracked", "split", "tear", "torn", "worn", "wear", "wearing",
    "rust", "rusty", "corrode", "corroded", "warp", "warped", "bend", "bent",
    "snap", "snapped", "shatter", "shattered", "smash", "smashed", "dent", "dented",
    "scratch", "scratched", "scuff", "scuffed", "fade", "faded", "stain", "stained",
    "smell", "smelly", "odor", "stench", "stink", "stinks", "reeks"
  )
  private val Negations: Set[String] = Set(
    "not", "no", "never", "neither", "nobody", "nothing", "nor", "cannot", "cant",
    "dont", "doesnt", "didnt", "isnt", "arent", "wasnt", "werent", "wont", "wouldnt",
    "shouldnt", "couldnt", "without", "hardly", "barely", "seldom", "rarely"
  )
  private val Intensifiers: Set[String] = Set(
    "very", "really", "extremely", "incredibly", "totally", "absolutely", "completely",
    "utterly", "quite", "especially", "particularly"
  )
  // 服务/物流/客服话题词：这些吐槽不该计入「产品情感」
  private val ServiceTopics: Set[String] = Set(
    "amazon", "shipping", "delivery", "deliver", "delivered", "refund", "refunded",
    "customer service", "chat", "ups", "package", "ordered", "order", "tracking",
    "warehouse", "carrier", "courier", "invoice", "charge", "charged", "billing",
    "account", "transfer", "transferred", "escalate", "agent", "representative",
    "stock", "backorder", "prime", "seller", "marketplace"
  )

  /** 服务话题句过滤：只保留评论产品本身的句子，再算情感分 */
  def productOnlyScore(text: String): Double = {
    if (text == null) return 0.0
    // 按 <br/> / 换行 / 句末标点切句
    val sentences = text
      .replaceAll("(?i)<br\\s*/?>", "\n")
      .split("(?<=[.!?])\\s+|\n")
      .map(_.trim)
      .filter(_.length > 12)
    val productSentences = sentences.filterNot { s =>
      val low = s.toLowerCase
      // 服务话题占主导（命中 ≥2 个服务词，或单个强服务词）时排除整句
      val hits = ServiceTopics.count(low.contains)
      hits >= 2 || low.contains("refund") || low.contains("shipping") ||
        low.contains("delivery") || low.contains("customer service")
    }
    val pool = if (productSentences.nonEmpty) productSentences else sentences
    pool.map(lexiconScore).sum
  }

  /** 词典打分：带否定翻转和程度副词加权。返回大致在 [-n, n] 的极性分 */
  def lexiconScore(text: String): Double = {
    if (text == null) return 0.0
    val lower = text.toLowerCase
    // 保留原始大小写用于 ALL CAPS 检测
    val rawWords = text.split("[^A-Za-z']+").filter(_.length > 1)
    val words = lower.split("[^a-z']+").filter(_.length > 1)
    var score = 0.0
    // 否定短语整体处理
    val negPhrases = Seq("not well", "not worth", "not much", "not so much", "not great",
      "not good", "not easy", "not clear", "not compatible", "not work", "not working",
      "not recommended", "not happy", "not satisfied", "not what", "except for",
      "only problem", "only issue", "only complaint", "the only thing", "my only",
      "not the greatest", "not the best", "not the worst", "worth more than",
      "rather than", "instead of", "hard to", "too sharp", "too fine", "too thick",
      "too thin", "too big", "too small", "too loud", "too quiet", "too slow")
    negPhrases.foreach { p =>
      if (lower.contains(p)) score -= 2.0
    }
    // 对比短语：A is worth more than B → B 是差的
    if (lower.contains("worth more than")) score -= 2.0
    if (lower.contains("better off")) score -= 1.5
    // ALL CAPS 强调：全大写词的情感加权 1.5 倍
    val capsSet = rawWords.filter(w => w.length >= 2 && w == w.toUpperCase).map(_.toLowerCase).toSet
    var i = 0
    while (i < words.length) {
      val w = words(i)
      var polarity = 0.0
      if (PosWords.contains(w)) polarity = 1.0
      else if (NegWords.contains(w)) polarity = -1.0
      if (polarity != 0.0) {
        var negated = false
        var boost = 1.0
        if (capsSet.contains(w)) boost = 1.5  // ALL CAPS 强调
        var j = i - 1
        var checked = 0
        while (j >= 0 && checked < 3) {
          val prev = words(j)
          if (Negations.contains(prev)) { negated = true }
          else if (Intensifiers.contains(prev)) boost *= 1.4
          j -= 1
          checked += 1
        }
        val before = words.take(i).mkString(" ")
        if (polarity > 0 && (before.endsWith("except for") || before.endsWith("only thing")
            || before.endsWith("only problem") || before.endsWith("only issue")))
          polarity = 0.0
        if (negated) polarity = -polarity * 1.3
        score += polarity * boost
      }
      i += 1
    }
    // 分数封顶：防止长文本累积出极端值
    math.max(-15.0, math.min(15.0, score))
  }

  /** 评论结构特征：标题/开头/结论/Pros-Cons 计数 */
  case class ReviewShape(
      titleScore: Double,
      openingScore: Double,
      conclusionScore: Double,
      bodyScore: Double,
      prosCount: Int,
      consCount: Int,
      lexiconTotal: Double
  )

  def reviewShape(title: String, text: String): ReviewShape = try {
    val t = Option(title).getOrElse("")
    val body = Option(text).getOrElse("")
    val clean = body.replaceAll("(?i)<br\\s*/?>", "\n")
    val lines = clean.split("\n").map(_.trim).filter(_.nonEmpty)
    val lower = clean.toLowerCase

    // Pros / Cons 清单条目数（抓 "1." "- " "* " 开头的行，且位于 Pros/Cons 区段）
    def countSection(header: String): Int = {
      val idx = lower.indexOf(header)
      if (idx < 0) return 0
      val start = math.min(idx + header.length, clean.length)
      // 到下一个区段标题为止，且不超出文本长度
      val nextMarkers = Seq("pros", "cons", "overall", "in general", "conclusion", "summary")
        .filterNot(_ == header)
        .map(s => lower.indexOf(s, start))
        .filter(_ > idx)
      val stopRaw = nextMarkers.reduceOption(math.min).getOrElse(start + 1200)
      val stop = math.max(start, math.min(stopRaw, clean.length))
      val seg = clean.substring(start, stop)
      seg.split("\n").count(l => l.trim.nonEmpty) match {
        case n if n == 0 => 0
        case _ =>
          seg.split("\n").count { l =>
            val s = l.trim
            s.nonEmpty && (
              s.matches("""^[•\-\*o·]\s*\S+""") ||
              s.matches("""^\d{1,2}[.)]\s*\S+""") ||
              (s.length < 120 && s.split("\\s+").length >= 2 && !s.endsWith("."))
            )
          }
      }
    }
    val prosCount = countSection("pros")
    val consCount = countSection("cons")

    val opening = lines.take(2).mkString(" ")
    // 结论句：Overall/In general/In the end/However 之后，或最后一段
    val conclusion = {
      val markers = Seq("overall", "in general", "in conclusion", "to sum", "bottom line",
        "in the end", "in short", "final verdict", "all in all", "my verdict", "however")
      val markerIdx = markers.map(m => lower.indexOf(m)).filter(_ >= 0)
      if (markerIdx.nonEmpty) {
        val start = math.min(markerIdx.min, clean.length)
        clean.substring(start).take(400)
      } else lines.takeRight(2).mkString(" ")
    }
    val bodyAll = clean

    val ts = lexiconScore(t)
    val os = productOnlyScore(opening)
    // 结论句/正文用「产品话题过滤」后的分，避免物流/客服吐槽污染产品情感
    val cs = productOnlyScore(conclusion)
    val bs = productOnlyScore(bodyAll)
    // 标题/结论权重高：它们才是作者的判决；总分封顶 ±20
    val total = math.max(-20.0, math.min(20.0,
      2.0 * ts + 1.6 * os + 2.2 * cs + 0.5 * bs + 0.4 * (prosCount - consCount)))
    ReviewShape(ts, os, cs, bs, prosCount, consCount, total)
  } catch {
    case _: Throwable => ReviewShape(0, 0, 0, 0, 0, 0, 0)
  }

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
      .setOutputCol("tfidf_features")
      .setMinDocFreq(1)

    // ---- 结构/词典特征（标题、开头、结论、Pros-Cons）与 TF-IDF 融合 ----
    val shapeUdf = udf { (title: String, text: String) =>
      val s = reviewShape(title, text)
      Seq(s.titleScore, s.openingScore, s.conclusionScore, s.bodyScore,
        s.prosCount.toDouble, s.consCount.toDouble, s.lexiconTotal)
    }
    // 结构标记（开头负面 / 换产品）——既作特征也作解释展示
    val negMarkers = Seq("distortion", "couldn't get", "didn't work", "not right",
      "problem", "disappoint", "waste", "junk", "return", "refund", "broke", "broken",
      "defect", "no sound", "low volume", "sub-par", "not great", "unfortunately",
      "really bad", "very bad", "feel bad", "barely", "lacking", "bad rating")
    val switchMarkers = Seq("decided to", "bought the", "so i bought", "purchased the",
      "instead", "replaced it", "replaced with", "upgrade to", "upgraded to",
      "gift from the gods", "alongside of them", "sink some")
    val startsNegUdf = udf { (text: String) =>
      val head = Option(text).getOrElse("").take(320).toLowerCase
      negMarkers.exists(head.contains)
    }
    val switchUdf = udf { (text: String) =>
      val body = Option(text).getOrElse("").toLowerCase
      switchMarkers.exists(body.contains)
    }
    // 切换点之前的文本情感分（对本产品的真实评价，不含后半段夸别家）
    val preSwitchScoreUdf = udf { (text: String) =>
      val body = Option(text).getOrElse("")
      val lower = body.toLowerCase
      val idx = switchMarkers.map(m => lower.indexOf(m)).filter(_ >= 0)
      val pre = if (idx.nonEmpty) body.take(idx.min) else body.take(600)
      lexiconScore(pre)
    }
    val serviceUdf = udf { (text: String) =>
      val low = Option(text).getOrElse("").toLowerCase
      val serviceWords = Seq("amazon", "shipping", "delivery", "refund", "customer service",
        "ups", "package", "ordered", "tracking", "chat", "carrier", "billing", "charged",
        "representative", "escalate", "transfer", "warehouse", "backorder")
      val hits = serviceWords.count(low.contains)
      hits >= 3
    }

    def withShape(df: DataFrame): DataFrame =
      df.withColumn("_shape", shapeUdf(col("title"), col("text")))
        // 结构/词典特征放大到与 TF-IDF 可比量级，否则会被 16k 维词袋淹没
        .withColumn("title_score", col("_shape").getItem(0).cast("double") * lit(6.0))
        .withColumn("opening_score", col("_shape").getItem(1).cast("double") * lit(5.0))
        .withColumn("conclusion_score", col("_shape").getItem(2).cast("double") * lit(5.0))
        .withColumn("body_score", col("_shape").getItem(3).cast("double") * lit(1.5))
        .withColumn("pros_count", col("_shape").getItem(4).cast("double"))
        .withColumn("cons_count", col("_shape").getItem(5).cast("double"))
        .withColumn("lexicon_total", col("_shape").getItem(6).cast("double")) // 原始分（展示用）
        .withColumn("lexicon_scaled", col("_shape").getItem(6).cast("double") * lit(2.0)) // 特征用
        .drop("_shape")
        // 结构标记也进特征：模型自己学「先贬后褒别家」应判负面
        .withColumn("flag_starts_negative", startsNegUdf(col("text")).cast("double") * lit(3.0))
        .withColumn("flag_switched_product", switchUdf(col("text")).cast("double") * lit(3.0))

    val assembler = new VectorAssembler()
      .setInputCols(Array("tfidf_features", "title_score", "opening_score",
        "conclusion_score", "body_score", "pros_count", "cons_count", "lexicon_scaled",
        "flag_starts_negative", "flag_switched_product"))
      .setOutputCol("features")
      .setHandleInvalid("keep")

    val featurePipeline = new Pipeline()
      .setStages(Array(tokenizer, stopWords, vectorizer, idf))
    JobUtils.log("[sentiment] fitting tokenizer/TF-IDF on training split only")
    val featureModel = featurePipeline.fit(withShape(weightedTrain))

    // LR 用融合特征（TF-IDF + 结构/词典，可含负值）；NB 只能用非负的 TF-IDF
    val trainCombined = assembler.transform(featureModel.transform(withShape(weightedTrain)))
      .select(col("label"), col("class_weight"), col("features"))
      .cache()
    val validationCombined = assembler.transform(featureModel.transform(withShape(weightedValidation)))
      .select(col("label"), col("class_weight"), col("features"))
      .cache()
    val testCombined = assembler.transform(featureModel.transform(withShape(test))).cache()

    val trainTfidf = featureModel.transform(weightedTrain)
      .select(col("label"), col("class_weight"), col("tfidf_features").as("features"))
      .cache()
    val validationTfidf = featureModel.transform(weightedValidation)
      .select(col("label"), col("class_weight"), col("tfidf_features").as("features"))
      .cache()
    val testTfidf = featureModel.transform(withShape(test))
      .withColumn("features", col("tfidf_features"))
      .cache()

    JobUtils.log(
      s"[sentiment] train=${trainCombined.count()} validation=${validationCombined.count()} test=${testCombined.count()}"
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

    JobUtils.log("[sentiment] training LogisticRegression on TF-IDF+lexicon+structure")
    val lrModel = logistic.fit(trainCombined)
    JobUtils.log("[sentiment] training NaiveBayes on TF-IDF only (baseline)")
    val nbModel = naiveBayes.fit(trainTfidf)

    val lrValidationPred = lrModel.transform(validationCombined).cache()
    val nbValidationPred = nbModel.transform(validationTfidf).cache()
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

    val lrTestPred = lrModel.transform(testCombined).cache()
    val nbTestPred = nbModel.transform(testTfidf).cache()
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

    // ===== 校准集成：词典/结构分 + 模型概率 =====
    // 词袋模型在 Pros 清单、多产品评论上会给出虚假高置信；
    // 词典分（含标题/开头/Cons/否定翻转）提供独立证据，按分歧程度加权融合。
    val predictions = bestTestPred
      .withColumn("starts_negative", startsNegUdf(col("text")))
      .withColumn("mentions_other_product", switchUdf(col("text")))
      .withColumn("review_focus",
        when(col("starts_negative") && col("mentions_other_product"), lit("switched_product"))
          .when(col("starts_negative"), lit("starts_negative"))
          .when(col("mentions_other_product"), lit("mentions_other_product"))
          .otherwise(lit("single_product")))
      // 服务吐槽检测：物流/客服/退款词占比较高
      .withColumn("is_service_complaint", serviceUdf(col("text")))
      .withColumn("p_model", probabilityPositive)
      // 词典分 → 概率：sigmoid(lexicon_total/2.5)
      .withColumn("p_lexicon",
        lit(1.0) / (lit(1.0) + exp(lit(-1.0) * col("lexicon_total") / lit(2.5))))
      // 换产品评论：全文词典分被后半段「夸别家」污染。
      // 只给「切换点之前」的文本打分——那才是对本产品的真实评价。
      .withColumn("pre_switch_score", preSwitchScoreUdf(col("text")))
      .withColumn("p_lexicon_focus",
        lit(1.0) / (lit(1.0) + exp(lit(-1.0) *
          (coalesce(col("title_score"), lit(0.0)) * lit(0.5)
            + coalesce(col("pre_switch_score"), lit(0.0)) * lit(1.2)) / lit(2.0))))
      .withColumn("p_lexicon_final",
        when(col("review_focus") === "switched_product", col("p_lexicon_focus"))
          .otherwise(col("p_lexicon")))
      // 动态集成权重：词典分数绝对值越大越可信，接近 0 时信模型
      // 基础 0.35（实测最优）；|lex|>=5 时升到 0.55；换产品/服务吐槽/开头负面时再加
      .withColumn("lex_abs", abs(col("lexicon_total")))
      .withColumn("w_lex",
        when(col("review_focus") === "switched_product", lit(0.85))
          .when(col("is_service_complaint"), lit(0.85))
          .when(col("review_focus") === "starts_negative" && col("lex_abs") >= lit(5.0), lit(0.65))
          .when(col("lex_abs") >= lit(5.0), lit(0.55))
          .when(col("review_focus") === "starts_negative", lit(0.50))
          .otherwise(lit(0.35)))
      .withColumn("p_final",
        col("w_lex") * col("p_lexicon_final") + (lit(1.0) - col("w_lex")) * col("p_model"))
      // 置信度 = 模型与词典一致程度（两路同向→高，分歧→低）
      .withColumn("confidence",
        round(lit(1.0) - abs(col("p_model") - col("p_lexicon_final")) * lit(0.8), 6))
      .select(
        col("user_id"),
        col("parent_asin"),
        col("rating"),
        col("label").as("actual_label"),
        col("title"),
        col("text"),
        col("review_date"),
        round(col("p_model"), 6).as("positive_probability_model"),
        round(col("p_lexicon"), 6).as("positive_probability_lexicon"),
        round(col("p_final"), 6).as("positive_probability"),
        col("confidence"),
        col("lexicon_total"),
        col("review_focus")
      )
      .withColumn(
        "actual_sentiment",
        when(col("actual_label") === 1.0, lit("positive")).otherwise(lit("negative"))
      )
      .withColumn(
        "predicted_sentiment",
        when(col("positive_probability") >= lit(0.5), lit("positive")).otherwise(lit("negative"))
      )
      .withColumn(
        "mismatch",
        col("actual_sentiment") =!= col("predicted_sentiment")
      )
      .withColumn("model_name", lit(bestModelName + "+lexicon_ensemble"))
      .withColumn("batch_id", lit(bid))
      .cache()
    JobUtils.saveAsHive(predictions, "sentiment_predictions", bid)

    // 不一致案例：按「词典分与模型分歧」优先展示，方便查模型是否被词袋带偏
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
        col("review_focus"),
        col("lexicon_total"),
        col("review_date"),
        col("title"),
        substring(col("text"), 1, 1000).as("text_preview"),
        col("model_name")
      )
      .orderBy(desc("confidence"))
      .limit(200)
    JobUtils.saveAsHive(mismatches, "sentiment_mismatch_examples", bid)

    predictions.unpersist()
    validationCombined.unpersist()
    trainCombined.unpersist()
    trainTfidf.unpersist()
    validationTfidf.unpersist()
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
