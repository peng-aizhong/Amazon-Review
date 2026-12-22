package com.amazonreviews.spark

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

/**
 * 实验四与实验五的联动预聚合。
 *
 * 在线图页面只读取本作业产生的小结果表，不在 HTTP 请求中临时 JOIN
 * 47 万用户、49 万边和用户风险表。
 */
object GraphRiskSummaryJob {

  def run(spark: SparkSession): String = {
    spark.sql("USE amazon_reviews")
    val bid = JobUtils.batchId("exp-graph-risk")

    val userNodes = spark.table("graph_node_results")
      .filter(col("node_type") === "user")
      .select(
        col("node_name").as("user_id"),
        col("degree").cast("int").as("degree")
      )

    val userRisk = spark.table("user_anomaly_results")
      .select(
        col("user_id"),
        col("user_risk_score").cast("double").as("user_risk_score"),
        col("anomaly_level")
      )

    val userCommunity = spark.table("graph_node_community")
      .filter(col("node_type") === "user")
      .select(
        col("node_name").as("user_id"),
        col("community_id")
      )

    val base = userNodes
      .join(userRisk, Seq("user_id"), "inner")
      .join(userCommunity, Seq("user_id"), "left")
      .select(
        col("user_id"),
        col("degree"),
        col("user_risk_score"),
        col("anomaly_level"),
        col("community_id")
      )
      .cache()

    val baseRows = base.count()
    JobUtils.log(s"[graph-risk] joined user nodes with risk/community rows=$baseRows")

    val riskByDegree = base
      .withColumn(
        "deg_bucket",
        // degree 是图中关联商品节点数（不是评论条数），命名与口径一致
        when(col("degree") <= 1, lit("A 关联1个商品"))
          .when(col("degree") <= 3, lit("B 关联2-3个商品"))
          .otherwise(lit("C 关联4个及以上商品"))
      )
      .groupBy(col("deg_bucket"))
      .agg(
        count(lit(1)).as("user_cnt"),
        round(avg(col("user_risk_score")), 4).as("avg_risk"),
        sum(
          when(col("anomaly_level").isin("high", "medium"), lit(1)).otherwise(lit(0))
        ).as("anom_cnt")
      )
      .orderBy(col("deg_bucket"))
      .withColumn("batch_id", lit(bid))
    JobUtils.saveAsHive(riskByDegree, "graph_risk_by_degree", bid)

    val riskByType = base
      .withColumn(
        "utype",
        when(
          col("anomaly_level").isin("high", "medium"),
          lit("B 中高风险用户")
        ).otherwise(lit("A 正常用户"))
      )
      .groupBy(col("utype"))
      .agg(
        count(lit(1)).as("cnt"),
        round(avg(col("degree")), 3).as("avg_degree")
      )
      .orderBy(col("utype"))
      .withColumn("batch_id", lit(bid))
    JobUtils.saveAsHive(riskByType, "graph_risk_by_type", bid)

    val communityRisk = base
      .filter(col("community_id").isNotNull)
      .groupBy(col("community_id"))
      .agg(
        count(lit(1)).as("user_cnt"),
        sum(
          when(col("anomaly_level").isin("high", "medium"), lit(1)).otherwise(lit(0))
        ).as("anom_cnt")
      )
      .filter(col("anom_cnt") > 0)
      .orderBy(desc("anom_cnt"), desc("user_cnt"))
      .limit(20)
      .withColumn("batch_id", lit(bid))
    JobUtils.saveAsHive(communityRisk, "graph_community_risk", bid)

    // 混合社区商品明细只保留少量代表记录，供页面展示。
    val mixedIds = spark.table("graph_community_results")
      .filter(
        col("user_count").cast("int") > 0 &&
          col("product_count").cast("int") > 0
      )
      .select(col("community_id"))
      .distinct()
      .limit(50)
      .collect()
      .map(_.get(0))
      .toSeq

    val mixedDetail =
      if (mixedIds.isEmpty) {
        spark.emptyDataFrame
          .select(
            lit(null).cast("long").as("community_id"),
            lit(null).cast("string").as("node_type"),
            lit(null).cast("string").as("node_name"),
            lit(null).cast("string").as("display_name")
          )
      } else {
        spark.table("graph_node_community")
          .filter(
            col("node_type") === "product" &&
              col("community_id").isin(mixedIds: _*)
          )
          .select(
            col("community_id"),
            col("node_type"),
            col("node_name")
          )
          .join(
            spark.table("products").select(
              col("parent_asin"),
              col("title")
            ),
            col("node_name") === col("parent_asin"),
            "left"
          )
          .select(
            col("community_id"),
            col("node_type"),
            col("node_name"),
            coalesce(col("title"), col("node_name")).as("display_name")
          )
          .limit(500)
      }
    val mixedDetailOut = mixedDetail.withColumn("batch_id", lit(bid))
    JobUtils.saveAsHive(mixedDetailOut, "graph_mixed_products", bid)

    base.unpersist()
    s"exp-graph-risk done: rows=$baseRows, mixed communities=${mixedIds.size}"
  }

  def main(args: Array[String]): Unit = {
    val spark = LocalSpark.get("graph-risk-summary")
    try println(run(spark)) finally spark.stop()
  }
}
