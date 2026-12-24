package com.amazonreviews.spark

import org.apache.spark.graphx._
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{SparkSession}
import org.apache.spark.sql.functions._

/**
 * 实验五：用户—商品二部图 + Louvain 社区发现（GraphX 自实现）。
 *
 * 修复要点：
 *  - 节点 ID 用 zipWithUniqueId，避免 31 位哈希冲突
 *  - 邻居社区权重按 (节点, 社区) 分别累加
 *  - 模块度 2m = sum(edge weights) * 2
 *  - 小图内置校验
 *
 *  输出 graph_node_results / graph_edge_results / graph_community_results / graph_node_community
 */
object GraphCommunityJob {

  /** 模块度 Q = Σ_c [ Σin_c/(2m) - (Σtot_c/(2m))² ] */
  private def modularity(g: Graph[Long, Double], m: Double): Double = {
    if (m == 0.0) return 0.0
    // 社区内边权和 Σin（无向边只存一次，直接累加）
    val inW = g.triplets
      .filter(t => t.srcAttr == t.dstAttr)
      .map(_.attr).sum()
    // 社区总强度 Σtot
    val totByComm = g.aggregateMessages[Double](
      ctx => { ctx.sendToSrc(ctx.attr); ctx.sendToDst(ctx.attr) },
      _ + _
    ).join(g.vertices)
      .map { case (_, (k, c)) => (c, k) }
      .reduceByKey(_ + _)
      .map(_._2)
    val second = totByComm.map(t => (t / (2 * m)) * (t / (2 * m))).sum()
    inW / (2 * m) - second
  }

  /**
   * Louvain（GraphX 并行近似实现）：每轮基于上一轮社区快照批量评估 ΔQ，
   * 选择最大正增益迁移。非逐节点串行标准 Louvain，不保证每轮 Q 严格单调，
   * 已记录每轮 Q 与迁移数以便验证；小图 selfTest 守住正确性底线。
   */
  def louvain(g: Graph[Long, Double], maxPasses: Int = 12): Graph[Long, Double] = {
    val m = g.edges.map(_.attr).sum()
    if (m == 0.0) return g
    val m2 = m * 2.0 // 2m

    var current = g
    var lastQ = modularity(current, m)
    JobUtils.log(f"[louvain] pass=init Q=$lastQ%.6f")
    for (pass <- 0 until maxPasses) {
      // 节点强度 k_i
      val degrees = current.aggregateMessages[Double](
        ctx => {
          ctx.sendToSrc(ctx.attr)
          ctx.sendToDst(ctx.attr)
        },
        _ + _)

      // 社区总强度 Σin（按当前社区标签）
      val communityStrength = current.vertices.join(degrees)
        .map { case (id, (c, k)) => (c, k) }
        .reduceByKey(_ + _)

      val degreesB = current.vertices.sparkContext.broadcast(degrees.collectAsMap())
      val commB = current.vertices.sparkContext.broadcast(communityStrength.collectAsMap())

      // 邻居按社区分别累计边权
      val neighArr = current.aggregateMessages[Array[(Long, Double)]](
        ctx => {
          ctx.sendToSrc(Array((ctx.dstAttr, ctx.attr)))
          ctx.sendToDst(Array((ctx.srcAttr, ctx.attr)))
        },
        (a, b) => a ++ b)

      val neighByComm = neighArr.map { case (id, arr) =>
        val summed = arr.groupBy(_._1).map { case (c, vs) => (c, vs.map(_._2).sum) }
        (id, summed)
      }

      val moved = current.vertices.leftOuterJoin(neighByComm).map { case (id, (comm, neighOpt)) =>
        val k = degreesB.value.getOrElse(id, 0.0)
        val ownComm = comm
        val neighMap = neighOpt.getOrElse(Map.empty[Long, Double])
        val wOwn = neighMap.getOrElse(ownComm, 0.0)
        val sA = commB.value.getOrElse(ownComm, 0.0) - k
        // 评估所有邻居社区的 ΔQ，取最大正增益（不是只看连接权重）
        var bestComm = ownComm
        var bestGain = 0.0
        neighMap.foreach { case (nComm, wB) =>
          if (nComm != ownComm) {
            val sB = commB.value.getOrElse(nComm, 0.0)
            val gain = (wB - wOwn) / m - k * (sB - sA) / (2.0 * m * m)
            if (gain > bestGain) {
              bestGain = gain
              bestComm = nComm
            }
          }
        }
        (id, bestComm)
      }

      // 同步批量更新下，同一社区的节点可能选到不同目标（互相迁移 → 标签振荡），
      // 因此把 (原社区, 目标社区) 视为合并边，对社区小图求连通分量：
      // 同分量社区归并到最小社区号（确定性、社区只合并不分裂 → 必收敛）。
      val ownByVertex = current.vertices.join(moved) // (id, (own, best))
      val mergeEdges = ownByVertex
        .filter { case (_, (own, best)) => own != best }
        .map { case (_, (own, best)) => Edge(own, best, 1.0) }
        .distinct()
      val nextVertices: Graph[Long, Double] =
        if (mergeEdges.isEmpty()) current
        else {
          val cg = Graph.fromEdges[Long, Double](mergeEdges, 0L).connectedComponents()
          val canon = cg.vertices.collect().toMap // 社区标签 -> 连通分量最小标签
          val nv = ownByVertex.map { case (id, (own, _)) => (id, canon.getOrElse(own, own)) }
          Graph[Long, Double](nv, current.edges, 0L)
        }
      val changed = current.vertices.join(nextVertices.vertices)
        .filter { case (_, (a, b)) => a != b }.count()
      val q = modularity(nextVertices, m)
      current = nextVertices
      JobUtils.log(f"[louvain] pass=$pass changed=$changed Q=$q%.6f (ΔQ=${q - lastQ}%.6f)")
      lastQ = q
      // 收敛：无节点迁移，或达到最大轮数
      if (changed == 0) return current
    }
    current
  }

  /** 小图校验：两个稠密团 + 一条弱桥 → 不能全部并成一个社区 */
  def selfTest(spark: SparkSession): Boolean = {
    val sc = spark.sparkContext
    val edges = Seq(
      Edge(1L, 2L, 1.0), Edge(2L, 3L, 1.0), Edge(1L, 3L, 1.0),
      Edge(4L, 5L, 1.0), Edge(5L, 6L, 1.0), Edge(4L, 6L, 1.0),
      Edge(3L, 4L, 0.05))
    val verts = (1L to 6L).map(i => (i, i: Long))
    val g = Graph(sc.parallelize(verts), sc.parallelize(edges), 0L)
    val clustered = louvain(g, 12)
    val labels = clustered.vertices.collect().toMap
    val comms = labels.values.toSet
    // 硬性要求：不能 6 个点全挤一个社区；两团不应互相吞并
    val notAllSame = comms.size >= 2
    val okA = labels(1L) == labels(2L) && labels(2L) == labels(3L)
    val okB = labels(4L) == labels(5L) && labels(5L) == labels(6L)
    val okSplit = labels(1L) != labels(4L)
    val ok = notAllSame && okA && okB && okSplit
    println(s"[louvain selfTest] comms=${comms.size} A=$okA B=$okB split=$okSplit labels=${labels.toSeq.sortBy(_._1)}")
    ok
  }

  def run(spark: SparkSession): String = {
    spark.sql("USE amazon_reviews")
    val bid = JobUtils.batchId("exp5")

    val testOk = selfTest(spark)
    if (!testOk) {
      throw new IllegalStateException("Louvain self-test failed: two cliques must form separate communities")
    }

    val edgesDf = spark.table("user_product_edges")
      .select(col("user_id"), col("parent_asin"))
      .groupBy(col("user_id"), col("parent_asin"))
      .agg(count(lit(1)).cast("double").as("w"))

    // 节点：U:/P: 前缀区分，zipWithUniqueId 保证唯一
    val userRows = edgesDf.select(col("user_id")).distinct()
      .rdd.map(r => ("user", "U:" + r.getString(0)))
    val prodRows = edgesDf.select(col("parent_asin")).distinct()
      .rdd.map(r => ("product", "P:" + r.getString(0)))
    val rawNodes: RDD[(String, String)] = userRows.union(prodRows)
    val namedNodes = rawNodes.zipWithUniqueId()
      .map { case ((typ, name), id) => (name, (id, typ)) }

    val idMap = namedNodes.map { case (name, (id, _)) => (name, id) }
    // 分布式 Join 构边，避免全量 collectAsMap 到 Driver（约 50 万节点）
    val userIds = idMap.filter(_._1.startsWith("U:")).map { case (n, i) => (n.drop(2), i) }
    val prodIds = idMap.filter(_._1.startsWith("P:")).map { case (n, i) => (n.drop(2), i) }
    val edgeTriplets = edgesDf.rdd.map(r => (r.getString(0), (r.getString(1), r.getDouble(2))))
      .join(userIds)
      .map { case (_, ((prod, w), uId)) => (prod, (uId, w)) }
      .join(prodIds)
      .map { case (_, ((uId, w), pId)) => (uId, pId, w) }

    val nodes: RDD[(VertexId, (String, String))] = namedNodes
      .map { case (name, (id, typ)) => (id, (typ, name.drop(2))) }

    val eRdd: RDD[Edge[Double]] = edgeTriplets.map { case (u, p, w) => Edge(u, p, w) }

    val eDedup = eRdd.map(e => ((e.srcId, e.dstId), e.attr))
      .reduceByKey(_ + _)
      .map { case ((s, d), w) => Edge(s, d, w) }

    val g = Graph(nodes, eDedup, ("none", ""))
    val nUser = nodes.filter(_._2._1 == "user").count()
    val nProd = nodes.filter(_._2._1 == "product").count()
    val nEdge = eDedup.count()
    JobUtils.log(s"[graph] users=$nUser products=$nProd edges=$nEdge")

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

    val gInit = Graph(nodes.map { case (id, _) => (id, id: Long) }, eDedup, 0L)
    val clustered = louvain(gInit, 10)

    val commAssign = clustered.vertices.map { case (id, c) => (id, c) }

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

    s"exp5 done: nodes/edges/communities (Louvain selfTest=$testOk), batch=$bid"
  }

  def main(args: Array[String]): Unit = {
    val spark = LocalSpark.get("graph-louvain")
    try println(run(spark)) finally spark.stop()
  }
}
