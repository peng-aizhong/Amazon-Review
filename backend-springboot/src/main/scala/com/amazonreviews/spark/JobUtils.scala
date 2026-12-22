package com.amazonreviews.spark

import java.time.Instant

import org.apache.spark.sql.{DataFrame, SaveMode, SparkSession}

/**
 * 各实验作业公共工具：Hive 写出、任务元数据、统计辅助。
 */
object JobUtils {

  val AnalysisRoot: String = "hdfs://namenode:9000/amazon-reviews/analysis"

  /** 写 Parquet 到 HDFS 并注册/覆盖 Hive 外部表（显式 schema，避免 infer 失败） */
  def saveAsHive(df: DataFrame, tableName: String, batchId: String, partitions: Int = 2): Long = {
    val spark = df.sparkSession
    val path = s"$AnalysisRoot/$tableName"
    val nParts = math.max(1, math.min(partitions, 8))
    df.coalesce(nParts).write.mode(SaveMode.Overwrite).parquet(path)
    spark.sql(s"DROP TABLE IF EXISTS amazon_reviews.$tableName")
    val cols = df.schema.fields.map(f => s"`${f.name}` ${f.dataType.simpleString}").mkString(", ")
    spark.sql(
      s"""CREATE EXTERNAL TABLE IF NOT EXISTS amazon_reviews.$tableName ($cols)
         |STORED AS PARQUET LOCATION '$path'""".stripMargin)
    val n = spark.sql(s"SELECT COUNT(*) FROM amazon_reviews.$tableName").head().getLong(0)
    println(s"[$tableName] rows=$n batch=$batchId")
    n
  }

  /** 生成任务批次号 */
  def batchId(prefix: String): String = s"$prefix-${System.currentTimeMillis()}"

  /** 打印进度 */
  def log(msg: String): Unit = println(s"[job] ${Instant.now()} $msg")
}
