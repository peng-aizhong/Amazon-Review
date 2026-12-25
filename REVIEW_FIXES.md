# 审查问题修复记录（2026-12-24）

依据代码审查报告的三级优先级逐项处理。本文件记录**已完成的代码/数据改动、验证结果、以及仍需说明的局限**。
（详细数字在 `experiments/` 与 `experiments/rag_eval/`。）

## 一、第一优先级（影响正确性）

### 1. 统一 review_id（完成）
- **规则**（唯一实现 `com.amazonreviews.util.ReviewId`）：
  `review_id = sha256_hex(user_id || parent_asin || timestamp || title || text)`；
  完全相同的重复内容按数据顺序追加 `_2`、`_3`。
- **数据回填**：`ReviewIdBackfillJob.scala`（POST /api/jobs/run?job=review_id_backfill）
  把 `processed_bak` 的完整数据回填后写入 `data/collect/processed/`（现为主数据目录，`processed_bak` 保留作备份）。
  - 500,000 行 → 494,476 个唯一内容 + 4,638 组重复（5,524 条以 `_2/_3` 消歧）；
  - `review_text_features` 与 `reviews_clean` 逐行对齐并写入同一 `review_id`。
- **代码**：
  - `CollectService` 采集阶段生成并持久化（改为同一 sha256 规则，含 title/text）；
  - `JobUtils.ensureReviewId()` 优先读取持久化列，缺失时用同一确定性公式（去掉 `monotonically_increasing_id` 不稳定序号）；
  - `RagCorpusBuilder` 用持久化 `review_id` 作为 Lucene 文档 id：`rev:<review_id>`；
  - `AnomalyDetectionJob` / `DuplicateReviewJob` 改为按 `review_id` join（修复 join 后 `user_id` 歧义）。
- **验证**：`scripts/test_data_integrity.py` 13/13 通过（唯一性、抽样重算公式、缺失率、对齐、边口径、图片）。

### 2. 统计口径（完成核对）
| 数字 | 含义 |
|---|---|
| 500,000 | 评论行数 |
| 494,476 | 唯一内容组（5,524 行完全重复，`_2/_3`） |
| 494,031 | 去重 `(user_id, parent_asin)` 边数（同一用户对同一商品多条评论合并为一条边） |
| 21,164 / 21,165 | 商品知识文档 / 分析结果文档 |
| 106,054 / 21,145 | 图片记录 / 有主图商品数 |

### 3. product_images 本机 + Docker 链路（完成，Docker 未实测）
- `compose.yaml`：挂载 `./data/collect/processed:/app/data:ro`（现含 `product_images.parquet` 与带 `review_id` 的 `reviews_clean.parquet`）；
  新增 `RAG_INDEX_DIR=/rag/index`、`RAG_MODEL_DIR=/rag/model` 及对应卷 `./data/rag_index`、`./models`。
- `LocalCatalog` 已在同目录/回退目录注册 `product_images`；`RagService.productCard` 的查询字段与 parquet schema 一致。
- 前端 `RagChat.vue` 图片加载失败显示"暂无图片"占位（`@error`）。
- ⚠️ Docker 守护进程本轮未运行，Docker 模式未实测（本机模式已验证）。

### 4. RAG Embedding 模型确认（完成）
- `GET /api/rag/status` 新增：`embedding_model` 区分 `bge-small-en-v1.5(onnx-int8)` / `(onnx-fp32)` / `hash-bag-fallback`，
  `embedding_is_onnx`，以及 `review_vector_coverage`。
- 实际加载日志：`[rag-embed] ONNX model_int8.onnx loaded, dim=384`。
- 向量化覆盖率（如实披露）：**122,124 / 500,000 = 24.4%**（`helpful_vote>=3` 或低分长评或长文）；
  其余仅 BM25 全文索引。构建结束写入 `rag_index/reviews/metrics.json`。

### 5. RAG KNN 过滤下推（完成）
- `HybridRetriever` 把 `asin`、`rating_i in [1,2]` 构造为 Lucene `Query` 传入
  `KnnFloatVectorQuery(field, vec, k, filter)`（过滤在 KNN 检索阶段生效，不再"先取 topK*4 再过滤"）；
  候选数放大为 `max(topK*8, 40)`。BM25 与 KNN 使用同一 `rating_i` 定义（1/2 星）。

### 6. Kafka + Flink（代码完成，端到端未实测）
- `FlinkAlertJob`：启用 Checkpoint（10s，EXACTLY_ONCE，RETAIN_ON_CANCELLATION，`FLINK_CHECKPOINT_DIR` 可配）。
- 告警唯一 ID `alert_id = parent_asin:window_start:alert_type`，`DedupAlertFunction`（ValueState，随 Checkpoint 持久化）去重。
- Sink 改为 `AlertJsonlSink`（复用单个 writer，不每条重开文件）；运行时指标写入 `flink_alert_stats.json`
  （处理事件数、窗口数、去重前后告警数、吞吐 events/s、窗口延迟）。
- 新增 `AlertIngestJob`（`/api/jobs/run?job=alert_ingest`）：JSONL → 去重 → Parquet/Hive 表 `flink_alerts`；
  `LocalCatalog.AnalysisTables` 注册 `flink_alerts`。
- 业务口径：窗口规则为**异常预警线索**，不代表已证实刷单/虚假评论（与 README 口径一致）。
- ⚠️ 本机 Docker/Kafka 未运行，未做重复回放端到端验证。

## 二、第二优先级（实验质量，进行中）

### RAG：Reranker + 评估（本次新增）
- **Cross-encoder Reranker**：`Reranker.scala`（`ms-marco-MiniLM-L-6-v2` ONNX int8，模型在 `models/ms-marco-MiniLM-L-6-v2/`；
  `BertTokenizer.encodePair` 实现 `[CLS] query [SEP] doc [SEP]`）。
- `HybridRetriever.search(..., mode)` 支持 4 种检索模式：`bm25` / `vec` / `rrf`（默认）/ `rrf_rerank`（RRF 候选池 → 交叉编码器重排）。
  `POST /api/rag/ask` 可传 `"retrieval_mode"` 切换，响应 `retrieval` 字段回显实际模式。
- **评测**：`scripts/rag_eval.py`
  - `build`：从真实数据生成 27 条、6 类查询（ASIN 精确 / 中文属性 / 品牌品类 / 对比 / 多轮指代 / 推荐解释）的**规则弱标注**测试集
    （gold 规则：低分评论 / helpful 前 12 / 属性关键词）；
  - `run --mode bm25|vec|rrf|rrf_rerank`：计算 Recall@8、Precision@8、MRR、NDCG@8、ASIN 命中率、商品卡命中、
    引用准确率、抽取式忠实性、上下文延续等；结果写入 `experiments/rag_eval/eval_results*.json`。
  - ⚠️ 该测试集是规则弱标注，不是人工逐条标注；正式报告须如实说明。

- 负采样代码已严格排除全部已知边（`sample_neg_dst` 残留即抛异常），测试边/验证边不进入训练邻接。
  | 方法 | 测试 AUC |
  |---|---|
  | random | 0.5000 |
  | user_degree | 0.5000 |
  | degree_product | 0.5028 |
  | **popularity（商品训练度）** | **0.9162** |
  这是评估协议的问题（负样本均匀抽商品 → 热门商品天然更可能成为正例），应在报告局限中如实说明，
  后续可用 popularity-matched 负采样重新评估。

### 其他（待完成）
- 异常检测人工案例复核、近重复准确率/召回率、商品风险敏感性分析：需先重跑对应 Spark 作业（见下）。
- KMeans：`experiments/kmeans_metrics.json` 已有 3 seeds（42/43/44: 0.4120/0.4073/0.2799），
  seed 44 落入较差局部最优；`data/analysis/kmeans_seed_stability` 只有 1 行，需要重跑 kmeans 作业补齐。
- 趋势预测：已有 `trend_metrics_after_fix.json` 基线（persistence/moving average/linear/RF），可补曲线图。

## 三、第三优先级（工程与交付，部分完成）
- 新增 `scripts/test_data_integrity.py`（13 项检查，已通过）。
- `scripts/smoke-test.sh` 默认端口改为 8085，并加入 `/rag/status`、`/rag/products/search`。
- 仍缺：完整单元测试体系、Docker/Flink 端到端测试、运行截图、正式 Word 报告。

## 四、本轮环境说明
- 由于本机 Docker 未启动、Hive Metastore（:9083）未运行，本机验证后端用 `AMAZON_USE_HIVE=false`（Spark 内存 catalog + 临时视图）启动；
  Docker 模式与 Hive Metastore 模式需分别在 Docker 启动后验证。
- 数据目录：`data/collect/processed` 为完整主数据（含回填 `review_id` + 商品图片）；`processed_bak` 未改动。
- `data/analysis` 目前仅有 sentiment/kmeans 结果；anomaly/duplicate/graph/risk/trend 等结果缺失，
  且旧结果是在旧 review_id 规则下生成的，**必须用新代码重跑**（见下）。

## 五、已知遗留（待下一轮/需环境）
1. RAG 评论索引重建完成后：四组检索模式评测（bm25/vec/rrf/rrf_rerank）并填写结果；
2. 重启后端（加载修复后的 AnomalyDetectionJob/DuplicateReviewJob/AlertIngestJob/Reranker）后，
   重跑 `anomaly`、`duplicate`、`risk`、`user_anomaly`、`louvain`、`graph_risk`、`trend`、`kmeans`、`review_stats`；
   验证 RAG 证据 `rev:<review_id>` 能在 `review_anomaly_results` / `duplicate_review_pairs` 中查到；
3. Docker 模式验证（`compose.yaml` 挂载 processed + rag_index + models）；
4. Kafka/Flink 重复回放去重与 Checkpoint 恢复验证；
5. 正式报告（模板 24 页）与真实运行截图；用户个人信息/分工/参考文献；
7. 异常/近重复/风险的人工复核与敏感性分析。

---

## 六、本轮最终验证结果（2026-12-24 23:30）

### RAG 索引重建（完成）
- `reviews` 索引：**499,972 文档**（`text` 非空过滤），`DONE` + `metrics.json` 已写入；
  向量化 **122,119 条（24.43%）**；构建中断两次后断点续建成功。
- `GET /api/rag/status`：`embedding_model=bge-small-en-v1.5(onnx-int8)`、`embedding_is_onnx=true`、
  `review_vector_coverage={total:499972,indexed:499972,vectorized:122119}`。

### RAG 评测结果（27 条 / 6 类，规则弱标注）

| 指标 | bm25 | vec | rrf | rrf_rerank |
|---|---|---|---|---|
| Hit@8 | 0.5926 | **0.6296** | 0.5926 | 0.5556 |
| Recall@8 | 0.2723 | 0.2731 | 0.2723 | 0.2676 |
| Precision@8 | 0.2037 | 0.2269 | 0.2037 | 0.1991 |
| MRR | **0.4204** | 0.3368 | 0.4204 | 0.4078 |
| NDCG@8 | 0.2897 | 0.2660 | 0.2897 | 0.2894 |
| 平均延迟(s) | 1.35 | 2.14 | 1.61 | 1.56 |

- 全模式：`same_asin_ratio=0.9352`、`product_hit=0.9630`、`citation_accuracy=1.0`、
  `faithfulness_extractive=1.0`、`context_ok=1.0`。
- 按类别 Hit@8（rrf）：ASIN 精确 0.90 / 中文属性 0.333 / 品牌品类 0 / 对比 0 / 多轮指代 0.75 / 推荐 1.0。
- **发现**：
  1. RRF 与 BM25 结果几乎完全一致（RRF 的 k=60 下若两路 top 互不重叠，top-1 得分并列 1/61，
     融合未产生区分度）——RRF 参数/加权有待调优；
  2. **交叉编码器 Reranker 未带来提升**（Hit@8 0.556 vs 0.593、MRR 0.408 vs 0.420）——
     通用 ms-marco 模型与"电商评论+中文问题"领域不匹配，如实记录为负结果；
  3. 中文属性查询（attr_cn）与对比类偏弱：属性词映射靠人工词典，证据排序靠 BM25 关键词；
  4. 品牌品类定位已修复为"全量标题多词打分 + 标题开头品牌词加分"，
     Blink/Audio-Technica/Midland 三条均可定位到对应品牌商品；
     brand 类 Hit@8=0 主要是弱标注 gold 绑定到"期望 ASIN 的 helpful 评论"而系统定位到同品牌同品类另一型号所致。
- 评测结果文件：`experiments/rag_eval/eval_results_{bm25,vec,rrf,rrf_rerank}.json`。

### 已重跑 / 未完成的 Spark 作业（data/analysis）
- `review_anomaly_results`：✅ 已按新 review_id 重跑（494,476 行，含 `_2` 消歧 ID）；
- `duplicate_review_pairs`：部分（94,900 行，作业耗时过长被中断，需重跑）；`duplicate_review_groups` 缺失；
- `product_risk_results`、`user_anomaly_results`、graph/trend 等：**未重跑**（本轮时间不足/依赖 duplicate 等），
  需在下次启动后按序重跑：`anomaly → duplicate → user_anomaly → risk → louvain → graph_risk → trend → kmeans → review_stats`。
- env 提示：本机验证期间 Docker、Hive Metastore 未运行，使用 `AMAZON_USE_HIVE=false` 启动；
  正式演示前请启动 `docker compose -f docker/compose/hive-compose.yml up -d`（或 `start-project.ps1` 原有流程）。

---

## 七、00:00–01:10 补充修复（前端数据加载 + 数据清洗影响）

### 前端
- 逐接口排查后修复：35 个前端数据接口从「13 个空 + 1 个 500」变为 **35/35 有数据、无报错**。

### 原因 1：结果表缺失 → 重跑全部 Spark 作业
- `review_stats` ✓（5 张表）、`user_anomaly` ✓、`louvain` ✓（修复后）、`graph_risk` ✓（462,130 行）、
  `kmeans` ✓（K=4, silhouette 0.3417）、`trend` ✓（WAPE 60–62%，future 780 行）、
  `alert_ingest` ✓（`flink_alerts` 4,981 行）、`anomaly` ✓、`duplicate` pairs ✓（73,989 行，sha1/simhash/minhash）、
  `risk` ✓（阈值 med=0.2376 / high=0.3376）。
- **Louvain 修复**：同步批量更新在二团图上互相迁移导致自检失败 → 改为 (原社区, 目标社区) 合并边 +
  连通分量归并到最小社区号；`selfTest=true`。
- **趋势预测修复**：`udf { (seq: Seq[Row]) => ... }` 在 Spark 4 触发 `UnboundRowEncoder` →
  改用 SQL 数组函数 `element_at/size/greatest` 构造 lag/rolling 特征。
- **告警路径修复**：`/api/data/alerts` 本地找不到 `AMAZON_OUTPUT_DIR` 时回退到
  `data/model_output/flink_alerts.jsonl`；FlinkAlertJob 的 Windows 默认输出目录同步。

### 原因 2：23:06 外部数据清洗（dataprocessed_updated.py）→ 已适配
- 该脚本对评论做文本规范化 + 去重：500,000 → **494,476 行**（原带 review_id 版本备份在
  `processed/_backup/20261224_230643/`，新文件**没有 review_id 列**），导致 `duplicate=0`、`risk` 无法通过快照校验。
- 已按**清洗后的数据**重新回填 `review_id = sha256(user_id||parent_asin||timestamp||title||text)`
  （494,476 行全部唯一，无重复内容），并重启后端重新注册表后按序重跑上述作业。
- ⚠️ **RAG 评论索引与新数据不一致**：现有索引（499,972 文档）基于清洗前 500,000 份文本（含规范化前文本的哈希 id），
  与新 `processed` 的 review_id 对不上；需要重新构建 `reviews` 索引（约 2–3 小时，可断点续建）。
- ⚠️ `duplicate_review_groups` 仍缺失（duplicate 作业在写 groups 前被环境终止；pairs 已完整）。

---

## 八、用户行为风险算法修正与页面重构（2026-12-25）

- **问题诊断**：旧版 `UserAnomalyJob` 在全体 475,101 用户上估计 P5/P95，96.5% 单评论用户使短间隔/24h 集中阈值退化为 0/1，频率分母下限 1 天、评分模式无样本阻尼、突发两路重复计分，导致 2 条全五星评论即得到 1.000 高风险（旧版 1,922 高风险 + 127 中风险）。
- **算法修正**：分位数仅在评论数 ≥3 的可评估用户上估计；频率跨度下限 7 天；Burst 两路取 max；RatingPattern 乘 `min(n_reviews/10,1)` 阻尼；新增四级样本充分性（1~2 条证据不足权重 0；3~5 条 0.5；6~10 条 0.8；≥11 条 1.0），输出四维贡献、原始分、触发规则与规则明细。
- **重跑结果**：证据不足 473,179（99.60%）、正常 1,916、低风险 3、中风险 3、高风险 0；同步重跑 `graph_risk`、`risk`（阈值 0.2354/0.3351，高风险商品 3,354、中 5,222、低 12,588）。
- **页面与接口**：新增 `/api/data/users/overview`、`/users/{userId}/detail`，增强 `/users/anomaly` 筛选排序；`Users.vue` 重构为 KPI + 等级环形图/异常条形图/分数直方图 + 四维特征卡 + 模型说明与贡献图 + 可筛选明细表 + 用户详情抽屉（评论时间线）；明确“无真实标签口径”。
- **功能清理**：按用户要求彻底移除未采用的图神经网络实验（作业、脚本、指标、嵌入与文档引用）。
