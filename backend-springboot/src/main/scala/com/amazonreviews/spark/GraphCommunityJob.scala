package com.amazonreviews.spark

import scala.collection.mutable
import scala.util.hashing.MurmurHash3

import org.apache.spark.graphx._
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.storage.StorageLevel

/**
 * 实验五：用户—商品二部图 + Louvain 社区发现（GraphX 自实现，不用 GraphSAGE）。
 *
 *  输出 graph_node_results / graph_edge_results / graph_community_results
 */
object GraphCommunityJob {

  /** Louvain 单层迭代：节点尝试迁移到邻居社区，按模块度增益决定 */
  def louvain(g: Graph[Long, Double], maxPasses: Int = 10): Graph[Long, Double] = {
    val m2 = g.edges.map(e => e.attr * 2.0).sum() * 2.0 // 2m（带权）
    if (m2 == 0.0) return g

    var current = g
    for (pass <- 0 until maxPasses) {
      // 每个节点的社区强度 k_i 与社区总强度 Σin
      val degrees = current.aggregateMessages[Double](
        ctx => {
          ctx.sendToSrc(ctx.attr)
          ctx.sendToDst(ctx.attr)
        },
        _ + _).map { case (id, k) => (id, k) }

      val communityStrength = current.vertices
        .join(degrees)
        .map { case (id, (c, k)) => (c, k) }
        .reduceByKey(_ + _)

      val degreesB = current.vertices.sparkContext.broadcast(degrees.collectAsMap())
      val commB = current.vertices.sparkContext.broadcast(communityStrength.collectAsMap())

      // 收集邻居社区及边权
      val neigh = current.aggregateMessages[(Long, Double)](
        ctx => {
          ctx.sendToSrc((ctx.dstAttr, ctx.attr))
          ctx.sendToDst((ctx.srcAttr, ctx.attr))
        },
        (a, b) => (a._1, a._2 + b._2) // 同社区累加（近似）
      )

      // 对每个节点评估迁移
      val moved = current.vertices.leftOuterJoin(neigh).map { case (id, (comm, neighOpt)) =>
        val k = degreesB.value.getOrElse(id, 0.0)
        val ownComm = comm
        val ownStrength = commB.value.getOrElse(ownComm, 0.0) - k
        var bestComm = ownComm
        var bestGain = 0.0
        neighOpt.foreach { case (nComm, weight) =>
          if (nComm != ownComm) {
            val nStrength = commB.value.getOrElse(nComm, 0.0)
            // 模块度增益 ΔQ ≈ (w_in - k*nStrength/m) 的简化增量
            val gain = weight - (k * nStrength / m2)
            if (gain > bestGain) {
              bestGain = gain
              bestComm = nComm
            }
          }
        }
        (id, bestComm)
      }

      val newComm = current.vertices.map { case (id, c) => (id, c) }
        .join(moved)
        .map { case (id, (oldC, newC)) => (id, newC) }

      val next = Graph(newComm, current.edges, 0L)
        .mapVertices { case (_, c) => c }

      val changed = current.vertices.join(next.vertices)
        .filter { case (_, (a, b)) => a != b }.count()
      current = next
      JobUtils.log(s"[louvain] pass=$pass changed=$changed")
      // 防震荡：变化过多说明本轮未收敛，停止迭代
      if (changed == 0 || changed > current.vertices.count() * 0.9) return current
    }
    current
  }

  def run(spark: SparkSession): String = {
    spark.sql("USE amazon_reviews")
    val bid = JobUtils.batchId("exp5")

    val edgesDf = spark.table("user_product_edges")
      .select(col("user_id"), col("parent_asin"))
      .groupBy(col("user_id"), col("parent_asin"))
      .agg(count(lit(1)).cast("double").as("w"))

    val userRows = edgesDf.select(col("user_id")).distinct()
      .rdd.map(r => ("U:" + r.getString(0), r.getString(0)))
    val prodRows = edgesDf.select(col("parent_asin")).distinct()
      .rdd.map(r => ("P:" + r.getString(0), r.getString(0)))

    val nodes: RDD[(VertexId, (String, String))] = userRows.map { case (k, v) =>
      (MurmurHash3.stringHash(k).toLong & 0x7fffffffL, ("user", v))
    }.union(prodRows.map { case (k, v) =>
      (MurmurHash3.stringHash(k).toLong & 0x7fffffffL, ("product", v))
    })

    val eRdd: RDD[Edge[Double]] = edgesDf.rdd.map { r =>
      val u = MurmurHash3.stringHash("U:" + r.getString(0)).toLong & 0x7fffffffL
      val p = MurmurHash3.stringHash("P:" + r.getString(1)).toLong & 0x7fffffffL
      Edge(u, p, r.getDouble(2))
    }

    // 去重边
    val eDedup = eRdd.map(e => ((e.srcId, e.dstId), e.attr))
      .reduceByKey(_ + _)
      .map { case ((s, d), w) => Edge(s, d, w) }

    val g = Graph(nodes, eDedup, ("none", ""))
    val nUser = nodes.filter(_._2._1 == "user").count()
    val nProd = nodes.filter(_._2._1 == "product").count()
    val nEdge = eDedup.count()
    JobUtils.log(s"[graph] users=$nUser products=$nProd edges=$nEdge")

    // 基础度分析
    val deg = g.degrees
    val nodeDf = g.vertices.join(deg).map { case (id, ((typ, name), d)) =>
      (id, typ, name, d)
    }
    import spark.implicits._
    val nodeOut = nodeDf.toDF("node_id", "node_type", "node_name", "degree")
      .withColumn("batch_id", lit(bid))
    JobUtils.saveAsHive(nodeOut, "graph_node_results", bid)

    val edgeOut = eDedup.map(e => (e.srcId, e.dstId, e.attr)).toDF("src_id", "dst_id", "weight")
      .withColumn("batch_id", lit(bid))
    JobUtils.saveAsHive(edgeOut, "graph_edge_results", bid)

    // Louvain：初始社区 = 节点自身 id
    val gLong: Graph[Long, Double] = Graph(
      nodes.mapValues(_ => 0L).mapValues(x => x: Long),
      eDedup.map(e => Edge(e.srcId, e.dstId, e.attr)),
      0L)
    // 用节点 id 作为初始社区，保证类型 Long
    val gInit = Graph(nodes.map { case (id, _) => (id, id: Long) }, eDedup, 0L)
    val clustered = louvain(gInit, 8)

    val commAssign = clustered.vertices.map { case (id, c) => (id, c) }

    // 节点→社区映射（供前端展示社区成员/商品名/风险交叉）
    val nodeCommOut = commAssign.join(nodes)
      .map { case (id, (comm, (typ, name))) =>
        (java.lang.Long.valueOf(id), comm, typ, name)
      }
      .toDF("node_id", "community_id", "node_type", "node_name")
      .withColumn("batch_id", lit(bid))
    JobUtils.saveAsHive(nodeCommOut, "graph_node_community", bid)

    val communityStats = commAssign.join(nodes)
      .map { case (id, (comm, (typ, name))) => (comm, (typ, name, id)) }
      .groupByKey()
      .map { case (comm, iter) =>
        val arr = iter.toArray
        val users = arr.count(_._1 == "user")
        val prods = arr.count(_._1 == "product")
        (comm, users, prods, arr.length)
      }

    val prodRating = spark.table("v_product_features")
      .select(col("parent_asin"), col("avg_rating"), col("low_rating_ratio"))
      .filter(col("parent_asin").isNotNull && col("avg_rating").isNotNull)
      .as[(String, Double, Double)].rdd.map { case (p, a, l) =>
        (p, (a, if (l == null || l.isNaN) 0.0 else l))
      }
    val prodComm = commAssign.join(nodes)
      .filter(_._2._2._1 == "product")
      .map { case (id, (comm, (_, name))) => (name, comm) }
    val prodWithComm = prodComm.join(prodRating)
      .map { case (p, (comm, (avg, low))) => (comm, (avg, low)) }
      .groupByKey()
      .map { case (comm, iter) =>
        val arr = iter.toArray
        (comm, (arr.map(_._1).sum / arr.length, arr.map(_._2).sum / arr.length, arr.length))
      }

    val commOut = communityStats
      .map { case (c, u, p, n) => (c, (u, p, n)) }
      .leftOuterJoin(prodWithComm)
      .map { case (c, ((u, p, n), prodOpt)) =>
        val (avgR, lowR, pn) = prodOpt.getOrElse((0.0, 0.0, 0))
        (java.lang.Long.valueOf(c), Integer.valueOf(u), Integer.valueOf(p), Integer.valueOf(n),
          java.lang.Double.valueOf(avgR), java.lang.Double.valueOf(lowR), Integer.valueOf(pn))
      }
      .toDF("community_id", "user_count", "product_count", "total_nodes",
        "avg_product_rating", "low_rating_ratio", "rated_product_count")
      .withColumn("batch_id", lit(bid))
    JobUtils.saveAsHive(commOut, "graph_community_results", bid)

    s"exp5 done: nodes/edges/communities (Louvain), batch=$bid"
  }

  def main(args: Array[String]): Unit = {
    val spark = LocalSpark.get("graph-louvain")
    try println(run(spark)) finally spark.stop()
  }
}
