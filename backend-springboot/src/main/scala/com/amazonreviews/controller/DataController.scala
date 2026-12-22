package com.amazonreviews.controller

import com.amazonreviews.entity.ApiResponse
import com.amazonreviews.service.{CollectService, HiveService}
import org.springframework.web.bind.annotation._

/**
 * REST API（原 Pekko HTTP 路由迁入 Spring MVC）。
 *  GET /api/experiments        GraphSAGE 指标 + Hive 实时统计
 *  GET /api/products/search    商品名称搜索
 *  GET /api/collect/status     采集任务状态
 *  POST /api/collect/start     触发 Scala 数据采集
 */
@RestController
@RequestMapping(Array("/api"))
class DataController(hive: HiveService, collect: CollectService) {

  /** GraphSAGE 结果总览 */
  @GetMapping(Array("/experiments"))
  def experiments: String = {
    val embRows = hive.countOf("SELECT COUNT(*) cnt FROM user_graph_embeddings").getOrElse("0")
    val edgeRows = hive.countOf("SELECT COUNT(*) cnt FROM user_product_edges").getOrElse("0")
    val graphsage = readExpJson("graphsage_metrics.json")
    ApiResponse.ok(
      ApiResponse.obj(
        ("graphsage", graphsage),
        ("live", ApiResponse.obj(
          ("embedding_rows", ApiResponse.str(embRows)),
          ("edge_rows", ApiResponse.str(edgeRows))
        ))
      )
    )
  }

  /** 商品名称搜索 */
  @GetMapping(Array("/products/search"))
  def productSearch(@RequestParam(value = "q", required = false) q: String,
                    @RequestParam(value = "limit", required = false) limit: String): String = {
    val l = math.min(math.max(Option(limit).map(_.toInt).getOrElse(10), 1), 50)
    if (q == null || q.trim.isEmpty) ApiResponse.err(400, "q required")
    else ApiResponse.ok(ApiResponse.obj(
      ("items", ApiResponse.arr(hive.searchProducts(q, l))),
      ("limit", l.toString)))
  }

  /** 采集状态 */
  @GetMapping(Array("/collect/status"))
  def collectStatus: String = ApiResponse.ok(ApiResponse.obj(
    collect.collectStatus.toSeq.map { case (k, v) => (k, ApiResponse.str(v)) }: _*))

  /** 触发数据采集（异步执行，立即返回状态） */
  @PostMapping(Array("/collect/start"))
  def collectStart: String = {
    new Thread(() => collect.runCollection(), "collect-worker").start()
    ApiResponse.ok(ApiResponse.obj(("status", "\"started\"")))
  }

  private def readExpJson(name: String): String = {
    val base = sys.env.getOrElse("AMAZON_EXPERIMENTS_DIR", "/app/experiments")
    val p = s"$base/$name"
    try {
      val src = scala.io.Source.fromFile(p, "UTF-8")
      try src.mkString finally src.close()
    } catch {
      case _: Exception =>
        println(s"[api] WARN cannot read $p")
        "null"
    }
  }
}
