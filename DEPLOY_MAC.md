# Mac Docker 部署说明

本目录是成员 GitHub 项目的 Mac/Docker 适配版，保留原项目的 Scala/Spark 后端、Vue 页面和核心算法，并将 Windows 路径与外部 HDFS/Hive 依赖改为可移植的本地容器方案。

## 已部署组件

| 组件 | 容器 | 说明 |
|---|---|---|
| Vue 前端 | `amazon-review-frontend` | Nginx 静态站点，并反向代理 `/api` |
| Scala/Spark 后端 | `amazon-review-backend` | Spark `local[2]`、内存型 Session Catalog |
| Kafka | `amazon-review-kafka` | 单节点 KRaft |
| Kafka 初始化 | `amazon-review-kafka-init` | 自动创建回放 Topic |
| Flink 告警 | `amazon-review-alert-worker` | 本地 MiniCluster，消费 Kafka 并写告警文件 |

## 访问地址

- Web：<http://localhost:8080>
- 后端 API：<http://localhost:8085/api>
- Kafka：`localhost:9092`

## 启动和停止

在项目根目录（`compose.yaml` 所在处）：

```bash
docker compose up -d --build
```

或使用脚本（Mac + Colima 会自动拉起 Docker 引擎；Windows 装了 Docker Desktop 也可用）：

```bash
./scripts/start.sh
```

停止但保留分析结果：

```bash
docker compose stop
# 或 ./scripts/stop.sh
```

不要使用 `docker compose down -v`，除非确实要删除已经计算好的 Spark 结果。

## 数据挂载（与 Windows 本机直跑共用）

容器只读挂载（相对 `compose.yaml` 所在的项目根目录）：

```text
./data/collect/processed_bak -> /app/data
```

与 Windows 直跑时 `SparkConfig` 的默认数据目录**同一份数据**，不必拷贝两套。
分析结果统一写到 Docker 卷 `analysis-data`（容器内 `/analysis`），对应本机 `D:\AmazonReviews\data\analysis` 时可通过环境变量 `AMAZON_ANALYSIS_DIR` 对齐。

后端启动时加载：

- `reviews_clean.parquet`
- `review_text_features.parquet`
- `product_metadata.parquet`
- `user_product_edges.parquet`
- 三个 CSV 聚合表

Spark 分析结果持久化到 Docker 卷 `analysis-data`。后端重启后会重新注册这些结果。

## 已运行的离线作业

- 评论统计
- 评论异常检测
- Spark MLlib 评论情感分类
- Spark MLlib 商品 KMeans 分群
- 近重复评论
- 用户异常行为
- Louvain 图社区
- 图拓扑 × 用户风险预聚合
- 模型可解释性预聚合
- 商品风险评估
- 商品趋势预测

如果需要清空分析卷后重新生成：

```bash
./scripts/bootstrap-analysis.sh
```

作业通过项目原有 API 顺序提交：

```text
/api/jobs/run?job=review_stats
/api/jobs/run?job=anomaly
/api/jobs/run?job=sentiment
/api/jobs/run?job=duplicate
/api/jobs/run?job=user_anomaly
/api/jobs/run?job=louvain
/api/jobs/run?job=graph_risk
/api/jobs/run?job=explainability
/api/jobs/run?job=risk
/api/jobs/run?job=trend
```

## 实时预警演示

点击前端“实时预警 → 重放 Kafka”，或调用：

```bash
curl -X POST 'http://localhost:8085/api/jobs/run?job=replay'
```

适配版回放前 5 万条历史评论，Kafka 默认保留 1 小时消息。告警写入共享卷：

```text
/analysis/output/flink_alerts.jsonl
```

告警产品是历史评论回放演示，不代表接入真实 Amazon 线上流。

## 大模型 RAG 风险解释

风险页面每条商品记录都有“AI 解释”按钮，点击一次即可直接调用模型生成解释，不需要再次输入问题或二次确认。后端执行：

```text
商品风险字段 + 高分/低分原始评论
        ↓
结构化风险字段与原始评论证据
        ↓
OpenAI-compatible Chat Completions API
        ↓
通俗表达与证据完整性校验
```

配置外部模型：

```bash
cd amazon-review-deploy
cp .env.example .env
# 编辑 .env，填写 LLM_API_KEY、LLM_API_BASE 和 LLM_MODEL
docker compose up -d --force-recreate backend
curl http://localhost:8085/api/ai/status
```

默认配置面向 DeepSeek：

```text
LLM_API_BASE=https://api.deepseek.com/v1
LLM_MODEL=deepseek-chat
```

也可以切换成其他 OpenAI-compatible 服务，只需修改 base URL 与模型名。

没有设置 `LLM_API_KEY` 时，系统自动使用通俗的抽取式证据摘要。模型回答不得出现 `[F1]`、`[R1]` 或英文风险代码；若校验失败会自动降级。回答正文使用自然语言，风险字段和原始评论依据仍完整显示在回答下方。

接口：

```text
GET  /api/ai/status
POST /api/ai/product-risk/explain
Body: {"asin":"...","question":"为什么该商品是高风险？"}
```

## 当前部署边界

- 原项目的 HDFS、独立 Hive 和 MySQL 服务没有部署；本版用 Spark 本地文件与内存 Catalog 完成相同的 Web 查询链路。
- GraphSAGE 页面展示仓库已有指标 `AUC=0.7652 ± 0.0067`，没有在 4GB Docker 虚拟机内重新训练 PyTorch 图模型，因此 `embedding_rows` 为 0。
- 趋势预测目标泄漏已在部署版本修复并重跑；结果见 `experiments/trend_metrics_after_fix.json`。
- 其他已知口径问题仍需按代码审查报告修复，特别是 Isolation Forest、用户首条评论突发计数、商品重复比例和图社区实现。

## 常用排查命令

```bash
docker compose ps
docker compose logs -f --tail 100 backend
docker compose logs -f --tail 100 alert-worker
docker stats
curl http://localhost:8080/api/data/overview
```
