# Amazon Reviews 2023 · 评论可信度分析与商品质量风险预警系统

基于 **Scala / Apache Spark 4 / Hive / Spring Boot 3 / Vue3** 的大数据课程项目。
对 Amazon Reviews 2023 Electronics 数据集（50 万条评论、2.1 万商品、47.5 万用户）完成 9 个实验模块，并提供 Web 可视化。

> 当前仓库已增加 Mac/Linux 一键 Docker 部署、Spark MLlib 情感分类、商品 KMeans 分群、模型可解释性、RAG 风险解释和 GraphX/用户风险联动预聚合。
> 推荐先阅读 [DEPLOY_MAC.md](DEPLOY_MAC.md)。旧的 Windows/HDFS/Hive 启动流程仍保留在本文后半部分。

## Docker 快速启动（Mac/Linux）

前提：Docker Engine 可用，已安装 Colima 或 Docker Desktop；准备本项目使用的 `data/collect/processed` 数据目录
（含 `review_id` 回填后的 `reviews_clean.parquet` 与 `product_images.parquet`）。
`compose.yaml` 已挂载：`processed -> /app/data`、`data/rag_index -> /rag/index`、`models -> /rag/model`。

```bash
cd amazon-review-deploy
cp .env.example .env       # 可选：配置外部 LLM_API_KEY
./scripts/start.sh
```

访问：

- 前端：<http://localhost:8080>
- 后端：<http://localhost:8085/api>
- AI 状态：<http://localhost:8085/api/ai/status>

停止并保留分析结果：

```bash
./scripts/stop.sh
```

重新运行分析任务：

```bash
./scripts/bootstrap-analysis.sh
./scripts/smoke-test.sh
```

`.env` 已被 Git、Docker 构建上下文和提交清单排除；不要提交真实 API Key。

## 已知限制与结果口径

- 本项目没有真实虚假评论、商品故障、销量或退货标签；异常分数和商品风险等级都是代理信号，不代表已证实结论。
- Isolation Forest、用户突发计数、商品重复比例、Louvain 和近重复召回仍属于课程原型实现，正式研究使用前需要按代码审查继续修正。
- GraphSAGE 页面展示已有实验结果；Mac Docker 演示版不重新训练 PyTorch 图模型。
- 趋势预测目标是月度评论量，不是销量。
- LLM 风险解释只能使用检索到的风险字段和原始评论；未配置密钥时使用抽取式证据摘要。
- 当前自动化覆盖以 Docker 构建和 API 冒烟测试为主，尚缺少完整单元测试与大数据集群性能测试。
- RAG 语义向量只覆盖 24.4% 的高价值评论（其余仅 BM25 关键词检索）；40 万条长尾评论无向量。
- GraphSAGE 链路预测 AUC（0.7652）**低于**同一协议下的商品流行度基线（0.9162）——均匀负采样使"流行商品更容易被命中"，该 AUC 不能说明 GraphSAGE 学到了超出流行度的结构信息。
- RAG 评测集是规则弱标注（27 条），非人工逐条标注；检索指标只能作为相对参考。
- 商品风险评估六维加权权重为主观设定，未做真实故障标签校验。

| 模块 | 内容 |
|------|------|
| 实验一 | 评论基础统计（评分/文本/时间/Top 商品） |
| 实验二 | 异常评论检测（Z-Score + Isolation Forest） |
| 实验三 | 近重复评论（SHA1 + SimHash + MinHash） |
| 实验四 | 用户异常行为（四维风险评分） |
| 实验五 | 用户—商品二部图 + Louvain 社区发现（GraphX） |
| 实验六 | 商品质量风险（六维加权评分） |
| 实验七 | 趋势预测（LinearRegression + RandomForest） |
| 实验八 | 实时预警（Kafka 回放 + Flink 滚动窗口） |
| 实验九 | Hive SQL 在线分析与可视化工作台 |
| 扩展一 | Spark MLlib 情感分类（TF-IDF/CountVectorizer + LR/NaiveBayes） |
| 扩展二 | 商品 KMeans 分群与轮廓系数选择 |
| 扩展三 | 模型可解释性（系数、重要性、关键词、簇中心） |
| 扩展四 | Kafka + Flink 历史评论回放预警 |
| 扩展五 | 外部大模型 RAG 商品风险解释与证据展示 |

---

## 环境要求

| 软件 | 版本 | 说明 |
|------|------|------|
| JDK | 21 | 路径示例 `D:\jdk21\jdk-21.0.11` |
| Maven | 3.8+ | 编译后端 |
| Node.js | 18+ | 前端 Vite |
| Docker | 20+ | HDFS / Hive / MySQL（Hive 元数据） |
| Python | 3.11（可选） | GraphSAGE 训练、数据采集备用脚本 |

> **重要（JDK 21）**：Spark/Hive 需要 `--add-opens` 参数。已写入 `backend-springboot/.mvn/jvm.config`、
> `backend-springboot/pom.xml`（spring-boot 插件 jvmArguments）和 `start-project.ps1`，一般无需手动处理。

---

## 快速启动（推荐）

在项目根目录打开 PowerShell：

```powershell
# 1) 先启动 Docker 大数据环境（见下文「Docker 环境」）
# 2) 一键启动后端 + 前端（自动杀掉 8085/5173 旧进程）
.\start-project.ps1
```

等待 20~30 秒：

- 前端仪表盘：http://localhost:5173
- 后端 API：http://localhost:8085/api/...

也可以分开启动：

```powershell
.\start-project.ps1 -BackendOnly    # 只启后端
.\start-project.ps1 -FrontendOnly   # 只启前端
```

---

## 分步启动

### 1. Docker 环境（HDFS + Hive）

```powershell
cd docker\compose

# HDFS（namenode:9000，管理页 :9870）
docker compose -f hdfs-compose.yml up -d

# Hive Metastore（:9083，依赖 MySQL，见 hive-compose.yml）
docker compose -f hive-compose.yml up -d

# Kafka（可选，实验八用；也可用本机 Kafka 3.x，:9092）
docker compose -f kafka-compose.yml up -d
```

> Hadoop 运行数据目录在 `docker/hadoop/`（本仓库不包含，Docker 启动后自动生成）。
> Hive 连接的 MySQL 密码等配置见 `docker/hive/hive.env`。

### 2. 数据准备

仓库**不含**数据集（约 1.1GB）。二选一：

**方式 A：Scala 采集（后端启动后）**

```powershell
curl -X POST http://localhost:8085/api/collect/start
curl http://localhost:8085/api/collect/status
```

**方式 B：Python 采集**

```powershell
cd python-algorithms\data-collection
python collect_electronics_500k.py
```

原始数据来自 HuggingFace `McAuley-Lab/Amazon-Reviews-2023`（Electronics），
处理后写入 Hive 库 `amazon_reviews`（50 万条 Parquet）。

### 3. 后端（:8085）

```powershell
cd backend-springboot
mvn spring-boot:run
```

IDE 启动：直接 Run `com.amazonreviews.AmazonReviewsApplication`。

### 4. 前端（:5173）

```powershell
cd frontend\vue3-dashboard
npm install    # 首次
npm run dev
```

### 5. 运行实验任务

前端「实验任务」页一键触发，或命令行：

```powershell
curl -X POST "http://localhost:8085/api/jobs/run?job=review_stats"   # 实验一
curl -X POST "http://localhost:8085/api/jobs/run?job=anomaly"        # 实验二
curl -X POST "http://localhost:8085/api/jobs/run?job=duplicate"      # 实验三
curl -X POST "http://localhost:8085/api/jobs/run?job=user_anomaly"   # 实验四
curl -X POST "http://localhost:8085/api/jobs/run?job=louvain"        # 实验五
curl -X POST "http://localhost:8085/api/jobs/run?job=risk"           # 实验六
curl -X POST "http://localhost:8085/api/jobs/run?job=trend"          # 实验七
curl -X POST "http://localhost:8085/api/jobs/run?job=replay"         # 实验八（Kafka 回放）
curl http://localhost:8085/api/jobs/status
```

实验九无需任务：前端「Hive 数据分析」页可直接写 SELECT 查询。

---

## 页面导航（http://localhost:5173）

| 页面 | 路径 | 内容 |
|------|------|------|
| 系统总览 | `/` | 关键指标一览 |
| 评论统计分析 | `/stats` | 实验一 |
| 评论异常检测 | `/anomaly` | 实验二 |
| 近重复评论 | `/duplicate` | 实验三 |
| 用户异常行为 | `/users` | 实验四 |
| 用户—商品关系图 | `/graph` | 实验五（Louvain 社区） |
| 商品风险评估 | `/risk` | 实验六 |
| 商品趋势预测 | `/trend` | 实验七 |
| 实时预警 | `/alert` | 实验八 |
| RAG 智能问答 | `/rag` | 商品/评论知识检索 + 证据引用问答 |
| 实验任务 | `/experiments` | 手动触发 Spark 作业 |
| Hive 数据分析 | `/sql` | 实验九 SQL 工作台 |


---

## RAG 智能问答模块

基于混合检索（Lucene BM25 + HNSW 向量）的电商商品知识问答与评论证据检索。

**知识库**（构建后生成到 `data/rag_index/`）：

| 索引 | 内容 | 规模 |
|------|------|------|
| products | 商品知识文档（标题/类别/评分/价格/特点/描述） | 21,164 |
| reviews | 评论知识文档（一条评论一个文档，保留全部元数据）；**BM25 覆盖 499,950 条，语义向量仅覆盖其中 122,124 条（24.4%）** | 499,950 |
| analysis | 分析结果报告（风险评估、趋势预测） | 依分析结果 |

**技术栈**：Scala + Lucene 9（BM25 + HNSW 向量检索）+ ONNX Runtime（bge-small-en-v1.5，384 维，int8 量化）。
向量库不依赖 Docker/Qdrant，Lucene 原生 HNSW 与 Spring Boot 同进程部署。

**向量化策略（如实披露）**：50 万条评论全部进入 BM25 全文索引；语义向量只对"高价值证据"
生成（`helpful_vote >= 3` 或低分长评 `rating<=2 且长度>=150` 或长文 `长度>=400`），
合计 **122,124 条（24.4%）**。`GET /api/rag/status` 的 `review_vector_coverage` 返回实际计数；
若 ONNX 模型缺失会降级为 `hash-bag-fallback`（`embedding_is_onnx=false`），此时不是真正的语义向量。

**使用步骤**：

```bash
# 1) 准备 Embedding 模型（已下载到 models/，缺失时自动降级为哈希词袋）
#    models/bge-small-en-v1.5/{model.onnx, vocab.txt}

# 2) 构建知识库（首次约 2~3 小时（8 核 CPU）：全量 BM25 + 12 万条高价值评论语义向量；异步执行）
curl -X POST "http://localhost:8085/api/jobs/run?job=rag_build"

# 3) 查看索引进度
curl "http://localhost:8085/api/rag/status"

# 4) 提问
curl -X POST "http://localhost:8085/api/rag/ask" \
  -H "Content-Type: application/json" \
  -d '{"question":"B00YT6XQSE 这款商品有哪些主要问题？","topK":8}'
```

**问答能力**：商品知识问答 / 评论证据问答 / 商品对比分析 / 商品质量风险分析 / 推荐解释。
回答只基于检索证据，附证据编号可回溯原文；未配置 `LLM_API_KEY` 时用抽取式回答（引用证据原文拼接，零编造）。

**LLM 配置**（可选，OpenAI 兼容接口）：

```bash
export LLM_API_KEY=sk-xxx
export LLM_API_BASE=https://api.deepseek.com/v1   # 默认
export LLM_MODEL=deepseek-chat
```

### 统一 review_id（跨模块关联基础）

全项目唯一 ID 规则（`com.amazonreviews.util.ReviewId`）：

```
review_id = sha256_hex(user_id || parent_asin || timestamp || title || text)
完全相同内容的重复记录按数据顺序追加 _2、_3 …（冲突消歧）
```

- 采集阶段（`CollectService`）生成并持久化到 `reviews_clean.review_id` / `review_text_features.review_id`；
- 已有 50 万条数据用 `python-algorithms/data-collection/backfill_review_id.py` 回填到
  `data/collect/processed/`（494,476 个唯一内容 + 5,524 条消歧）：
  - 4,638 组完全相同的重复记录被 `_2/_3` 区分；
  - `review_text_features` 与 `reviews_clean` 按行一一对应；
- Spark 实验统一经 `JobUtils.ensureReviewId()` 读取该列（缺失时按同一公式派生）；
- RAG 评论文档 id = `rev:<review_id>`，因此**RAG 证据可直接回查异常检测/近重复/风险分析结果**。

### 数据统计口径

| 数字 | 含义 |
|------|------|
| 500,000 | 评论行数（`reviews_clean.parquet`） |
| 494,476 | 唯一内容组数（5,524 行为完全重复内容，已用 `_2/_3` 消歧） |
| 494,031 | 去重后的 `(user_id, parent_asin)` 边数（`user_product_edges.csv`，GraphSAGE 输入；同一用户多次评论同一商品合并为一条边） |
| 106,054 | 恢复的商品图片记录（21,145 个商品有主图） |
| 21,164 / 21,165 | 商品知识文档 / 分析结果文档 |

### RAG 检索质量评估

`scripts/rag_eval.py` 从真实数据构建 27 条、6 类查询的规则弱标注测试集
（ASIN 精确 / 中文属性 / 品牌品类定位 / 对比 / 多轮指代 / 推荐解释），
计算 Recall@K、Precision@K、MRR、NDCG@K、ASIN 正确率、引用准确率等：

```bash
python scripts/rag_eval.py build     # 生成 experiments/rag_eval/eval_set.jsonl
python scripts/rag_eval.py run       # 调 /api/rag/ask 评测 → experiments/rag_eval/eval_results.json
```

> 标注为**规则弱标注**（低分/高赞/关键词匹配），不是逐条人工标注；正式报告中应如实说明。

---

## 项目结构

```
AmazonReviews/
├── backend-springboot/        # Spring Boot 3 + Spark 4 单模块（:8085）
│   └── src/main/scala/com/amazonreviews/
│       ├── controller/        # REST API
│       ├── spark/             # 实验一~七 Spark 作业
│       ├── streaming/         # 实验八 Kafka + Flink
│       └── service/           # Hive 查询 / 数据采集
├── frontend/vue3-dashboard/   # Vue3 + ECharts（:5173）
├── python-algorithms/         # Python 采集 + GraphSAGE
├── docker/compose/            # HDFS / Hive / Kafka Compose
├── docker/hive/               # Hive 配置与镜像构建
├── docs/                      # 项目方案文档
├── experiments/               # GraphSAGE 实验指标
├── data/                      # 数据与模型输出（不入库）
└── start-project.ps1          # 一键启动脚本
```

---

## 常见问题

**1. 启动报 `InaccessibleObjectException` / `StringInternUtils`**
JDK 21 缺 `--add-opens`。确认用 `start-project.ps1` 启动，或检查 `pom.xml` 中 spring-boot 插件的 `jvmArguments`。

**2. Hive 表查询 500 / 表行数显示 `-`**
多半是 HDFS/Hive 容器没起来：`docker ps` 确认 `hadoop-namenode`、`hive-metastore` 为 Up。

**3. 前端空白 / 一直加载**
图分析页首次查询约 10~20 秒（之后走缓存）。若超时，刷新页面；后端需在 8085 可访问。

**4. 端口被占用**
`start-project.ps1` 会自动清理 8085/5173 旧进程。手动排查：`netstat -ano | findstr 8085`。

**5. 数据从哪来**
McAuley-Lab Amazon Reviews 2023（Electronics 子集），可由采集脚本下载；本仓库不携带原始数据。
