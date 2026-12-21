# 基于 GraphSAGE 图嵌入的电商用户行为分析系统

基于 **Spring Boot + Apache Spark + Scala + Vue3** 的 Amazon Reviews 电子产品数据分析与可视化平台。

## 项目简介

本系统对 Amazon Reviews 2023 Electronics 数据集（50 万条评论、2.1 万商品、47.5 万用户）进行图表示学习分析：
用 GraphSAGE 在用户—商品二部图上学习用户行为向量，通过链路预测任务检验学习效果（AUC=0.7652），
并以 Web 仪表盘可视化分析结果。

## 技术架构

### 后端技术栈
| 技术 | 版本 | 说明 |
|------|------|------|
| Spring Boot | 3.2.0 | 应用框架（单模块，IDE 直接 Run） |
| Apache Spark | 4.0.5 | 大数据处理（SQL/Hive/MLlib） |
| Scala | 2.13.16 | 开发语言 |
| JDK HttpClient | 21 | 数据采集（流式下载） |
| Java | 21 | 运行环境 |

### 前端技术栈
| 技术 | 版本 | 说明 |
|------|------|------|
| Vue | 3.5 | 前端框架 |
| ECharts | 5.5 | 图表可视化 |
| Vite | 5.4 | 构建工具 |

## 项目结构

```
AmazonReviews/
├── backend-springboot/          # 后端（单模块 Maven 工程）
│   ├── src/main/scala/com/amazonreviews/
│   │   ├── AmazonReviewsApplication.scala   # 启动类（IDE Run 这个）
│   │   ├── config/        # SparkConfig（SparkSession 工厂）
│   │   ├── controller/    # REST API（DataController）
│   │   ├── entity/        # 统一响应封装
│   │   ├── service/       # 业务逻辑（HiveService / CollectService）
│   │   ├── spark/         # Spark 作业（GraphAnalysisJob）
│   │   └── streaming/     # 流处理预留
│   ├── src/main/resources/application.yml
│   └── pom.xml
├── frontend/vue3-dashboard/     # Vue3 前端（:5173）
├── python-algorithms/           # GraphSAGE 训练脚本（graphsage.py）
├── data/
│   ├── collect/                 # 采集数据（raw + processed）
│   ├── model_input/             # GraphSAGE 输入（边列表）
│   └── model_output/            # GraphSAGE 输出（用户嵌入）
├── experiments/                 # 实验指标归档
└── docker/                      # HDFS/Hive 环境
```

**目录设计说明**：后端为单 Maven 模块（不再拆 backend / spark-jobs / common 多模块），
在 IntelliJ IDEA / Eclipse 中作为普通工程导入，直接运行 `AmazonReviewsApplication` 即可，
无需先 install 依赖模块，解决多模块工程在 IDE 中运行不便的问题。

## 运行方式

### 后端
IDE 直接 Run `com.amazonreviews.AmazonReviewsApplication`（JVM 建议加 `-Djava.net.preferIPv4Stack=true`），
或命令行：

```powershell
mvn spring-boot:run
# 或打包后
mvn package
java -jar target/amazon-reviews-spark-1.0-SNAPSHOT.jar
```

端口 8085（前端 vite 代理 /api → 8085）。

### 前端
```powershell
cd frontend/vue3-dashboard
npm run dev     # http://localhost:5173
```

### 数据采集（Scala，替代原 Python 脚本）
```powershell
curl -X POST http://localhost:8085/api/collect/start
curl http://localhost:8085/api/collect/status
```
`CollectService` 用 JDK HttpClient 流式下载 HuggingFace Electronics JSONL，
SHA1 确定性选品（目标 50 万条、单商品上限 5000 条），Spark 写出 Parquet。

## API

| 接口 | 说明 |
|------|------|
| GET /api/experiments | GraphSAGE 指标 + Hive 实时统计 |
| GET /api/products/search?q= | 商品名称搜索 |
| POST /api/collect/start | 触发 Scala 数据采集 |
| GET /api/collect/status | 采集进度 |

## 环境前提

- Docker：HDFS（namenode:9000）、Hive（Metastore :9083），见 `docker/`
- JDK 21、Maven、Python 3.11（graphsage.py 训练用）
