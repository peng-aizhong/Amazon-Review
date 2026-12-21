package com.amazonreviews.spark

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}
import java.time.Instant

import org.apache.hadoop.fs.{FileSystem, Path}
import org.apache.spark.sql.{SaveMode, SparkSession}

/**
 * GraphSAGE 图表示学习管线（由原 spark-jobs/GraphLearningPipeline 迁入）。
 *
 *  1) 导出二部图边 CSV（文件交换）
 *  2) 调用 graphsage.py（ExeRunner：无监督链路预测目标；测试边剔除防泄漏）
 *  3) 用户嵌入写入 Hive 表 user_graph_embeddings（64 维）
 *     + 指标 JSON experiments/graphsage_metrics.json
 *
 * 口径：嵌入仅用于"相似行为可计算"，不构成用户作弊认定。
 * 运行：IDE 直接 Run main，或 POST /api/graphsage/run（见 GraphController）。
 */
object GraphAnalysisJob {

  val EmbCsv: String = "D:\\AmazonReviews\\data\\model_output\\user_embeddings.csv"
  val MetricsJson: String = "D:\\AmazonReviews\\experiments\\graphsage_metrics.json"
  val Script: String = "D:\\AmazonReviews\\python-algorithms\\graph-learning\\graphsage.py"

  def run(spark: SparkSession): String = {
    val startedAt = System.currentTimeMillis()
    val batchId = s"stage4-sage-$startedAt"
    val analysisRoot = "hdfs://namenode:9000/amazon-reviews/analysis"
    val outputPath = s"$analysisRoot/user_graph_embeddings"
    spark.sql("USE amazon_reviews")

    // 1) 导出边
    val edges = spark.sql("SELECT DISTINCT parent_asin, user_id FROM user_product_edges")
    val dir = "file:///D:/AmazonReviews/data/model_input/graph_edges_dir"
    edges.coalesce(1).write.mode(SaveMode.Overwrite).option("header", "true").csv(dir)
    val base = new Path(dir)
    val fs = base.getFileSystem(spark.sparkContext.hadoopConfiguration)
    val part = fs.listStatus(base).filter(_.getPath.getName.startsWith("part-")).head.getPath
    println(s"[graphsage] edges exported -> $part")

    // 2) 调用 Python 训练（EXE 优先，回退解释器）
    val exe = new java.io.File("D:\\AmazonReviews\\executable\\graphsage\\graphsage.exe")
    val cmd: Seq[String] =
      if (exe.exists()) Seq(exe.getAbsolutePath)
      else Seq("D:\\python311\\python.exe", Script)
    val fullCmd = cmd ++ Seq("--edges", part.toString, "--output", EmbCsv,
      "--metrics", MetricsJson)
    val pb = new ProcessBuilder(fullCmd: _*)
    pb.redirectErrorStream(true)
    val logFile = Paths.get("D:\\AmazonReviews\\logs\\graphsage.log")
    Files.createDirectories(logFile.getParent)
    pb.redirectOutput(logFile.toFile)
    val proc = pb.start()
    val code = proc.waitFor()
    require(code == 0, s"graphsage.py failed exit=$code, see $logFile")

    // 3) 嵌入入 Hive
    val emb = spark.read.option("header", "true").option("inferSchema", "true")
      .csv("file:///" + EmbCsv.replace("\\", "/"))
    val embCols = emb.columns.filter(_ != "user_id").map(org.apache.spark.sql.functions.col)
    val out = emb
      .select((Seq(org.apache.spark.sql.functions.col("user_id")) ++ embCols): _*)
      .withColumn("batch_id", org.apache.spark.sql.functions.lit(batchId))
      .withColumn("generated_at", org.apache.spark.sql.functions.lit(Instant.now().toString))

    out.coalesce(1).write.mode(SaveMode.Overwrite).parquet(outputPath)
    val schemaCols = emb.columns.filter(_ != "user_id").map(c => s"`$c` DOUBLE").mkString(", ")
    spark.sql(
      s"""CREATE EXTERNAL TABLE IF NOT EXISTS amazon_reviews.user_graph_embeddings (
         |  user_id STRING, $schemaCols,
         |  batch_id STRING, generated_at STRING
         |) STORED AS PARQUET LOCATION '$outputPath'""".stripMargin)
    val tableRows = spark.sql("SELECT COUNT(*) FROM amazon_reviews.user_graph_embeddings")
      .head().getLong(0)
    println(s"[user_graph_embeddings] rows=$tableRows")

    // 任务元数据
    val metaJson =
      s"""{"job_name":"user_graph_embeddings","status":"SUCCESS","row_count":$tableRows,
         |"start_time":"${Instant.ofEpochMilli(startedAt)}","end_time":"${Instant.now()}",
         |"batch_id":"$batchId","algorithm":"graphsage-mean-2layer-hidden64-cpu"}""".stripMargin
    val metaPath = new Path(outputPath, "_meta/_job_meta.json")
    val out2 = fs.create(metaPath, true)
    try out2.write(metaJson.getBytes(StandardCharsets.UTF_8))
    finally out2.close()

    s"SUCCESS: $tableRows rows"
  }

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder().appName("graphsage-pipeline")
      .master("local[*]")
      .config("spark.sql.catalogImplementation", "hive")
      .config("hive.metastore.uris", "thrift://localhost:9083")
      .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:9000")
      .config("spark.hadoop.dfs.client.use.datanode.hostname", "true")
      .config("spark.driver.host", "localhost")
      .enableHiveSupport().getOrCreate()
    try println(run(spark)) finally spark.stop()
  }
}
