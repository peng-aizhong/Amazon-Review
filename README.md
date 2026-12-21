# Amazon Reviews 2023 · 评论可信度分析与商品质量风险预警系统

基于 **Scala / Apache Spark 4 / Hive / Spring Boot 3 / Vue3** 的大数据课程项目。
对 Amazon Reviews 2023 Electronics 数据集（50 万条评论、2.1 万商品、47.5 万用户）完成 9 个实验模块，并提供 Web 可视化。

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
| 实验任务 | `/experiments` | 手动触发 Spark 作业 |
| Hive 数据分析 | `/sql` | 实验九 SQL 工作台 |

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
