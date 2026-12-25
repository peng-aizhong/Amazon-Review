# -*- coding: utf-8 -*-
"""第7章 Web 可视化系统与系统测试"""


def write(r):
    r.h1("7　Web 可视化系统与系统测试")
    r.p(
        "本章说明系统如何把前几章的分析结果变成可交互的 Web 应用：先给出技术栈、项目结构与接口清单，再逐个介绍 18 个页面"
        "（含截图占位），然后给出数据完整性、接口冒烟与浏览器页面测试的结果，最后汇总分析结论、讨论问题与局限。"
    )

    # ------------------------------------------------------------------ 7.1
    r.h2("7.1　系统实现概述")
    r.h3("7.1.1　技术栈与项目结构")
    r.p(
        "系统采用“后端托管前端”的单端口模式：Spring Boot 3.2 提供 /api/** REST 接口，同时通过资源映射直接托管 Vue 3 构建产物 dist，"
        "浏览器访问 http://localhost:8085 即可使用全部功能，无需另起前端服务（开发时可另启 Vite 5173 热更新）。"
        "前端 18 个页面通过 Axios 调用后端接口，使用 ECharts 5.5.1 渲染折线图、柱状图、饼/环图、热力图等。主要技术栈如表 7-1。"
    )
    r.table(
        "表7-1　Web 端技术栈",
        ["层次", "技术", "版本", "用途"],
        [
            ["后端框架", "Spring Boot（Scala 2.13 混合工程）", "3.2.0", "REST API、静态资源托管（单端口 8085）、任务调度"],
            ["数据访问", "Spark SQL（4.0.5）+ Hive（3.1.3）", "4.0.5 / 3.1.3", "读取 data/analysis 结果表与 Hive 外部表（LocalCatalog 临时视图）"],
            ["前端框架", "Vue 3 + Vue Router", "3.5.13 / 4.5.0", "单页应用，18 个页面路由与侧边栏导航"],
            ["可视化", "ECharts", "5.5.1", "折线、柱状、饼/环图、热力图等图表渲染"],
            ["HTTP 客户端", "Axios", "1.7.9", "统一请求封装与错误处理，超时 300 s"],
            ["构建工具", "Vite", "5.4.11", "打包 dist 产物供后端托管"],
            ["检索与向量", "Lucene 9.11.1 + ONNX Runtime", "9.11.1", "BM25 + HNSW 向量检索、bge-small-en-v1.5 384 维句向量"],
            ["流处理", "Kafka + Flink", "3.9.1 / 1.20.0", "历史评论回放与 10 秒窗口预警"],
            ["部署", "Docker Compose / Windows 本机", "—", "多服务编排；本机无 Docker 时可用 AMAZON_USE_HIVE=false 启动"],
        ],
        font_size=8.2,
        col_align=["l", "l", "l", "l"],
    )
    r.p("项目根目录结构如下（节选）：")
    r.code(
        "代码7-1　项目根目录结构（节选）",
        "AmazonReviews/\n"
        "├── backend-springboot/                # Spring Boot 3.2 + Scala 2.13（:8085）\n"
        "│   └── src/main/scala/com/amazonreviews/\n"
        "│       ├── controller/                # REST 接口（Analysis / Rag / Jobs / Hive …）\n"
        "│       ├── spark/                     # 批处理作业（统计 / 异常 / 重复 / 用户 / 图 / 风险 / 趋势 / 情感 / 聚类）\n"
        "│       ├── streaming/                 # Kafka + Flink 实时预警（ReplayProducer / FlinkAlertJob）\n"
        "│       ├── rag/                       # Lucene 混合检索 + ONNX 句向量 + RAG 编排 + Reranker\n"
        "│       ├── service/                   # CollectService / HiveService\n"
        "│       └── util/ReviewId.scala        # 全局统一 review_id\n"
        "├── frontend/vue3-dashboard/           # Vue 3 + ECharts（15 个视图页面）\n"
        "├── python-algorithms/                 # 数据采集与辅助脚本\n"
        "├── scripts/                           # smoke-test.sh / rag_eval.py / test_data_integrity.py\n"
        "├── data/                              # processed 主数据、analysis 结果、rag_index、model_output\n"
        "├── experiments/                       # 各实验指标 JSON、RAG 评测集与结果\n"
        "└── docker/                            # hadoop / hive / kafka / mysql compose 配置",
    )

    r.h3("7.1.2　接口清单")
    r.p("后端按业务域提供数据查询、作业调度、RAG 问答、Hive SQL 与 AI 状态等接口，统一返回 {code, message, data} 结构。主要接口如表 7-2 所示。")
    r.table(
        "表7-2　主要 REST 接口清单",
        ["接口路径", "方法", "功能", "返回数据来源"],
        [
            ["/api/data/overview", "GET", "总览指标：评论/商品/异常/重复/风险分布/年度趋势", "reviews、review_anomaly_results、duplicate_review_pairs、product_risk_results"],
            ["/api/data/stats/rating、/stats/text、/stats/time、/stats/top-products、/stats/user-tail", "GET", "评分分布、文本统计、月度趋势、Top 商品、用户长尾", "review_rating_statistics、review_text_statistics、review_time_statistics、product_statistics、user_statistics"],
            ["/api/data/anomaly/dist、/anomaly/reasons、/anomaly/list", "GET", "异常等级分布；异常原因分布；异常评论明细（按等级筛选）", "review_anomaly_results"],
            ["/api/data/duplicate/summary、/duplicate/list", "GET", "近重复汇总；按方法（sha1/simhash/minhash）查明细", "duplicate_review_pairs"],
            ["/api/data/users/overview、/users/anomaly、/users/level-dist、/users/{userId}/detail", "GET", "用户风险总览（KPI/等级占比/分数直方图/特征统计）、可筛选候选明细与单用户行为证据", "user_anomaly_results、reviews"],
            ["/api/data/graph/overview", "GET", "节点类型分布、社区 Top、社区风险与混合社区", "graph_node_results、graph_community_results、graph_community_risk、graph_mixed_products"],
            ["/api/data/risk/dist、/risk/top、/risk/list", "GET", "风险等级分布、Top 风险商品、分级列表", "product_risk_results"],
            ["/api/data/trend/metrics、/trend/series、/trend/top-products", "GET", "预测误差指标、单商品预测序列、Top 商品", "product_trend_predictions、trend_feature_importance"],
            ["/api/data/sentiment/metrics、/sentiment/mismatches、/sentiment/summary、/sentiment/bert", "GET", "LR/NB 指标、DistilBERT 微调指标、文本-评分不一致样例、汇总", "sentiment_model_metrics、sentiment_mismatch_examples、sentiment_predictions、bert-sentiment-finetuned/metrics.json"],
            ["/api/data/clusters/metrics、/clusters/profile、/clusters/k-evaluation、/clusters/seed-stability", "GET", "KMeans 指标、簇画像、K 值评估、种子稳定性", "kmeans_model_metrics、kmeans_cluster_profile、kmeans_k_evaluation、kmeans_seed_stability"],
            ["/api/data/explain/trend、/explain/sentiment、/explain/kmeans", "GET", "趋势特征重要性、情感词权重、簇中心热力", "trend_feature_importance、sentiment_feature_weights、kmeans_cluster_centers"],
            ["/api/data/alerts、/data/alerts/stats、/data/flink/stats", "GET", "最近 30 条告警；全量累计类型/等级/趋势/Top 对象；Flink 滚动吞吐与延迟", "flink_alerts.jsonl、flink_alert_stats.json"],
            ["/api/stream/live/start、/live/stop、/live/status、/stream/status", "POST/GET", "启停 Wikimedia SSE 真实外部实时流并查看计数与速率", "Wikimedia EventStreams + Kafka"],
            ["/api/jobs/run?job=xxx、/api/jobs/status、/api/jobs/status/{job}", "POST/GET", "异步触发作业、查看 14 类作业状态与结果摘要", "JobsController（线程池 2 并发）"],
            ["/api/rag/status、/api/rag/ask、/api/rag/products/search、/api/hive/query", "GET/POST", "RAG 索引状态与问答、商品名搜索、Hive SQL 查询", "Lucene 索引 + ONNX EmbeddingService + HiveService"],
        ],
        font_size=7.6,
        col_align=["l", "c", "l", "l"],
    )

    # ------------------------------------------------------------------ 7.2
    r.h2("7.2　功能模块与页面展示")
    r.h3("7.2.1　页面总览")
    r.p(
        "系统共实现 15 个 Web 页面，覆盖统计、异常、重复、用户、图、风险、聚类、可解释性、趋势、预警、RAG 问答、任务管理与 SQL 工作台。"
        "页面清单与数据来源如表 7-3 所示。所有页面经 Playwright 无头浏览器逐页访问，未出现 JavaScript 运行时报错（见 7.3.3 节）。"
    )
    r.table(
        "表7-3　Web 页面清单（15 个）",
        ["序号", "页面", "路由", "主要数据接口", "功能说明"],
        [
            ["1", "系统总览", "/", "/api/data/overview", "指标卡 + 风险/异常分布 + 年度趋势"],
            ["2", "评论统计分析", "/stats", "/data/stats/*", "评分分布、文本统计、月度趋势、Top 商品、用户长尾"],
            ["3", "评论异常检测", "/anomaly", "/data/anomaly/*", "异常等级分布、原因分布、异常评论明细"],
            ["4", "评论情感分类", "/sentiment", "/data/sentiment/*", "LR/NB 指标、DistilBERT 微调指标、文本-评分不一致样例"],
            ["5", "近重复评论", "/duplicate", "/data/duplicate/*", "三种方法汇总与配对明细"],
            ["6", "用户异常行为", "/users", "/data/users/*", "KPI、等级/分数分布、样本充分性、四维特征、模型说明与贡献图、候选明细与用户详情抽屉"],
            ["7", "用户—商品关系图", "/graph", "/data/graph/overview", "节点分布、社区 Top、社区风险、混合社区"],
            ["8", "商品风险评估", "/risk", "/data/risk/*", "风险分布、Top 风险商品、等级列表"],
            ["9", "商品 KMeans 分群", "/clusters", "/data/clusters/*", "簇画像、K 值评估、种子稳定性"],
            ["10", "模型可解释性", "/explainability", "/data/explain/*", "情感词权重、趋势重要性、簇中心热力"],
            ["11", "商品趋势预测", "/trend", "/data/trend/*", "误差指标、商品预测曲线、Top 商品"],
            ["12", "实时预警", "/alert", "/data/alerts、/data/alerts/stats、/data/flink/stats", "累计类型/等级/趋势/Top 图表 + 实时吞吐趋势 + 最近 30 条告警"],
            ["13", "RAG 智能问答", "/rag", "/rag/*", "商品搜索点选、多轮问答、证据引用与商品卡"],
            ["14", "Hive SQL 数据分析", "/sql", "/hive/*", "表清单浏览、SQL 查询与结果表格"],
            ["15", "智能体 Agent", "/agent", "/agent/*", "多轮工具调用问答、状态与会话清理"],
            ["16", "商品对比分析", "/compare", "/data/compare、/products/search", "双商品评分/风险/趋势指标对比"],
            ["17", "商品详情分析", "/product", "/data/product/detail", "单商品评论、评分分布与风险画像"],
            ["18", "用户画像详情", "/user", "/data/user/detail", "单用户行为画像、评论时间线与风险依据"],
        ],
        font_size=7.8,
        col_align=["c", "l", "l", "l", "l"],
    )

    r.h3("7.2.2　数据总览看板")
    r.p(
        "打开系统默认进入“系统总览”，以卡片与图形汇总全局状态：评论总量 494,476、商品数量 21,164、异常评论线索 77,590、"
        "近重复评论对 73,989、高风险商品 3,354；下方展示风险等级分布（低 12,588 / 中 5,222 / 高 3,354）、异常等级分布"
        "（normal 416,886 / medium 49,016 / high 28,574）以及年度评论量趋势折线。页面用于管理者“一眼判断数据体量与风险规模”，"
        "数据来源为 /api/data/overview，对应第 3、4 章的统计、异常、重复与风险评估结果表。关键实现如代码 7-2 所示。"
    )
    r.code(
        "代码7-2　总览接口实现（AnalysisController 节选）",
        "@GetMapping(Array(\"/overview\"))\n"
        "def overview(): String = {\n"
        "  val risk = q(\"SELECT risk_level, COUNT(*) cnt FROM product_risk_results GROUP BY risk_level\")\n"
        "  val anom = q(\"SELECT anomaly_level, COUNT(*) cnt FROM review_anomaly_results GROUP BY anomaly_level\")\n"
        "  val years = q(\"SELECT period, review_count FROM review_time_statistics WHERE granularity='year' ORDER BY period\")\n"
        "  ApiResponse.ok(ApiResponse.obj(\n"
        "    (\"total_reviews\", ApiResponse.str(cnt(\"SELECT COUNT(*) cnt FROM reviews\"))),\n"
        "    (\"total_products\", ApiResponse.str(cnt(\"SELECT COUNT(*) cnt FROM products\"))),\n"
        "    (\"anomaly_total\", ApiResponse.str(cnt(\n"
        "       \"SELECT COUNT(*) cnt FROM review_anomaly_results WHERE anomaly_level IN ('high','medium')\"))),\n"
        "    (\"dup_total\", ApiResponse.str(cnt(\"SELECT COUNT(*) cnt FROM duplicate_review_pairs\"))),\n"
        "    (\"risk_dist\", \"[\" + risk.map(rowJson).mkString(\",\") + \"]\"),\n"
        "    (\"yearly\", \"[\" + years.map(rowJson).mkString(\",\") + \"]\")))\n"
        "}",
    )
    r.figure("7-1", "数据总览看板页面效果图", "浏览器打开 http://localhost:8085/ 的页面截图（含地址栏或页面标题，能看到 5 个指标卡与分布图）。")

    r.h3("7.2.3　评论统计分析页面")
    r.p(
        "统计分析页面（/stats）分为四块：① 评分分布柱状/环图（1～5 星评论数）；② 按评分档位的文本长度统计（均值、中位数、P95）；"
        "③ 月度/年度评论量趋势折线与低评分率折线（时间跨度 1999-12 至 2023-09）；④ Top 商品与用户长尾表格。"
        "页面支持在月度与年度粒度间切换，数据来自 /api/data/stats/rating、/stats/text、/stats/time、/stats/top-products、/stats/user-tail，"
        "对应 3.1 节的统计结果。"
    )
    r.figure("7-2", "评论统计分析页面效果图", "展示评分分布、文本长度统计、月度评论趋势与 Top 商品表格，能看清筛选控件与图例。")

    r.h3("7.2.4　评论情感分类页面")
    r.p(
        "评论情感分类页面（/sentiment）顶部以四张指标卡展示测试集评论数 67,420、文本预测与星级不一致样本 4,886、"
        "平均置信度及验证集选定模型；中部为测试集模型对比柱状图与指标表，列出 LR 与 NB 的 Accuracy、Macro-F1、负面 Recall、"
        "PR-AUC、ROC-AUC 与混淆矩阵四格；其下为预训练语言模型微调卡片，展示 DistilBERT 在 2,000 条训练 / 1,000 条测试子集上的 "
        "Accuracy 0.9020、Macro-F1 0.8621、ROC-AUC 0.9645、混淆矩阵与模型训练耗时 1,104.1 s，并标注该子集实验与全量 TF-IDF 基线的样本规模差异；"
        "底部为文本预测与星级弱标签不一致的高置信度案例表，并排列出 TF-IDF 与 DistilBERT 两类模型的预测情感与正类概率，支持展开查看评论全文与词典结构分。"
        "数据来自 /api/data/sentiment/metrics、/sentiment/bert、/sentiment/summary 与 /sentiment/mismatches，其中 BERT 预测来自导出的 int8 ONNX 模型对案例的逐条推理，对应 5.1 节。"
    )
    r.figure("7-3", "评论情感分类页面效果图", "展示 LR/NB 模型对比图与指标表、DistilBERT 微调指标卡与柱状图、文本—评分不一致案例表。")

    r.h3("7.2.5　异常检测、近重复与用户行为页面")
    r.p(
        "① 评论异常检测页面（/anomaly）：顶部显示异常等级分布（normal/medium/high）与异常原因分布，下方为可按等级筛选的异常评论明细表"
        "（review_id、parent_asin、user_id、评分、日期、异常分、异常原因），数据来自 review_anomaly_results；"
        "② 近重复评论页面（/duplicate）：按 sha1/simhash/minhash 三种方法切换，展示配对的两条评论原文、相似度、用户与商品，"
        "数据来自 duplicate_review_pairs；③ 用户异常行为页面（/users）：按第 3.4 节模型设计呈现，并在可视化上突出样本充分性与累计解释。"
        "顶部采用靛蓝渐变页头，并列放置“导出用户 CSV”与“无真实标签口径”标识，下方以提示条说明行为线索与刷评认定的边界；"
        "四项 KPI 卡（分析用户数 475,101、异常候选用户 6、高风险用户 0、证据不足用户 473,179）分别以蓝/靛/红/灰强调色、"
        "图标与占比进度条区分，直接显示“证据不足占全量 99.60%”“异常候选占可评估 0.31%”；"
        "风险等级环形图支持“可评估 / 全量”一键切换，中心显示对应人数，极小占比以右侧双列图例列出人数与占比，"
        "避免 99.60% 的灰色扇区把其余等级标签挤成一团；异常候选横向条形图以渐变色放大低/中/高风险并附等级阈值脚注；"
        "风险分数直方图按 0.40/0.55 阈值分色并叠加平滑趋势线；样本充分性四层卡片增加置信权重徽标与占比进度条；"
        "异常行为特征区由四维得分卡与四维雷达图、规则命中排行条形图组合呈现；"
        "模型说明区以标准 LaTeX 公式列出 $R_u$ 定义、四维权重、计算依据、样本置信权重与等级阈值，并给出当前候选用户的四维加权贡献条形图；"
        "明细表支持按风险等级与评论数筛选、按风险分或评论数排序，点击用户 ID 可进入用户画像详情，点击“行为证据”打开详情抽屉，"
        "展示原始分×置信权重的计算过程、具体规则数值与评论时间线（日期、商品、星级、相邻间隔、正文预览）。"
        "三个页面均明确标注“异常线索，非刷评认定”。"
    )
    r.figure("7-4", "评论异常检测页面效果图", "展示异常评论等级/原因分布图与明细表（含 review_id、评分、异常分、异常原因等列），能看清筛选控件。")
    r.figure("7-5", "近重复评论页面效果图", "展示某方法下的近重复评论对表格：两条评论原文、相似度、用户、商品与日期。")
    r.figure("7-6", "用户异常行为页面效果图", "展示渐变页头、四项彩色 KPI、可切换的风险等级环形图、异常候选横向条形图、风险分数直方图、样本充分性分层、四维特征雷达与规则命中、模型说明与贡献图、候选明细表；可另附“行为证据”抽屉截图（含评论时间线与四维贡献）。")

    r.h3("7.2.6　关系图与风险评估页面")
    r.p(
        "① 用户—商品关系图页面（/graph）：以节点类型统计（用户 475,101、商品 21,164）、社区规模 Top 列表、社区中高风险用户数、"
        "混合社区商品列表等表格展示图分析结果；② 商品风险评估页面（/risk）：展示风险等级分布（低/中/高）、Top 风险商品、"
        "可按等级筛选的商品列表（含 review_count、平均评分、低评分率、异常评论比例、近重复比例、异常用户比例、评论突增分、总分、"
        "风险原因）。数据分别来自 graph_* 与 product_risk_results，对应 4.1–4.4 节。"
    )
    r.figure("7-7", "用户—商品关系图页面效果图", "展示节点类型分布、社区榜单与社区风险表格，能看清图例与筛选。")
    r.figure("7-8", "商品风险评估页面效果图", "展示风险等级分布图与 Top 风险商品表格（含风险分、风险原因列）。")

    r.h3("7.2.7　趋势预测、聚类与可解释性页面")
    r.p(
        "① 商品趋势预测页面（/trend）：用户按商品（ASIN/名称搜索或 Top 商品列表）选择后，展示该商品月度评论量真实曲线与四种模型"
        "（persistence、MA3、LR、RF）的预测曲线，以及整体 MAE/RMSE/WAPE 指标卡（来自 /api/data/trend/metrics、/trend/series）；"
        "② 商品 KMeans 分群页面（/clusters）：展示 K=3～7 的轮廓系数对比、K=4 簇画像（商品数、平均评论数、平均评分、低评分率、"
        "验证购买率、平均文本长度）与种子稳定性；③ 模型可解释性页面（/explainability）：以条形图/热力图展示逻辑回归正负词权重、"
        "趋势模型特征重要性与 KMeans 簇中心 z 分数。对应 4.4、5.2、5.3 节。"
    )
    r.figure("7-9", "商品趋势预测页面效果图", "包含某商品“实际值 + 四种模型预测”折线图与指标卡，能看清图例、坐标轴与预测指标。")
    r.figure("7-10", "商品 KMeans 分群页面效果图", "展示 K 值轮廓系数对比与簇画像表格/图。")
    r.figure("7-11", "模型可解释性页面效果图", "展示情感词权重条形图与簇中心热力图。")

    r.h3("7.2.8　RAG 智能问答页面")
    r.p(
        "RAG 智能问答页面（/rag）是系统特色功能：顶部提供“不记得商品编号？输入商品名搜索”输入框（/api/rag/products/search，"
        "输入 weather radio、蓝牙耳机 等可下拉点选），选中商品作为当前上下文（可清除）；提问输入框支持自由中文问题，"
        "并保留多轮上下文（同一 session 中下一轮可直接说“它的用户评价怎么样？”）。回答区展示 AI 分析结果（标注“证据抽取式”"
        "或“外部大模型”、意图类型与检索模式）、商品卡片（含恢复的商品主图、评分、评论数、价格、分类，图片加载失败显示“暂无图片”）、"
        "证据表（证据编号、类型、星级、日期、是否验证购买、标题/正文原文与 review_id）。顶部状态栏显示知识库规模：商品 21,164、"
        "评论 499,972、分析 21,165，向量模型 bge-small-en-v1.5(onnx-int8)，以及 LLM 是否配置。该页面已通过截图验证可见真实商品图片、"
        "证据编号与风险分析结果。"
    )
    r.figure("7-12", "RAG 智能问答页面效果图", "展示一次中文提问后的页面：AI 回答区 + 商品卡（含图片）+ 评论证据表（带证据编号与星级）；能看清顶部状态栏与证据编号。")

    r.h3("7.2.9　实时预警与 Hive SQL 工作台")
    r.p(
        "① 实时预警页面（/alert）采用渐变页头与六项指标卡（累计保存告警、近 1 分钟新增、实时流速率、Flink 吞吐、"
        "平均窗口延迟(ms)、最后刷新时间），其中吞吐与延迟均取最近 10 秒滚动值并截断为非负，避免历史积压造成负值或异常峰值；"
        "中部为“真实外部实时流”控制卡片，展示 Wikimedia EventStreams 的启停按钮、运行状态、已处理条目、已推送 Kafka 数、"
        "实时速率与最近事件时间，同时提供“历史回放（5 万条）”功能；"
        "其下为累计统计与趋势区：累计告警类型环形图（四类）、累计告警等级玫瑰图（低/中/高三级）、"
        "近 20 分钟每分钟新增柱+累计折线双轴图、高频告警对象 Top 8 横向条形图（Amazon ASIN 映射为商品标题、Wikimedia 域名映射为中文来源名，悬浮显示完整名称与原始标识），以及每 2 秒采样的实时处理吞吐面积趋势图；"
        "再列出三级四类预警规则表与最近 30 条告警明细（支持类型与等级筛选）。"
        "所有统计图均由 /api/data/alerts/stats 读取全量落盘 flink_alerts.jsonl 计算，因此不会因只统计最近 30 条而每秒剧烈跳变。"
        "实测实时流约 7.5～8.0 条/秒，Flink 滚动吞吐约 7.5～8.7 事件/秒、平均窗口延迟约 3～4 ms，"
        "对应 2.5 节实时链路与 flink_alerts 表（历史回放基线 4,981 条，累计已近 2 万条）；"
        "② Hive SQL 数据分析工作台（/sql）提供表清单与 SQL 查询框，执行结果以表格展示，用于临时查询与结果导出前的数据核对。"
        "后台 14 类 Spark 作业统一由 POST /api/jobs/run?job=xxx 触发并经 /api/jobs/status 查询状态，"
        "不再单独设置前端“实验任务”页面，以简化导航层级、突出数据分析本身。"
    )
    r.figure("7-13", "实时预警页面效果图", "展示预警列表（告警类型/等级/窗口/商品/低评分率等）。")
    r.figure("7-14", "Hive SQL 工作台页面效果图", "展示表清单、SQL 输入框与查询结果表格。")

    r.h3("7.2.10　智能体、商品对比与详情页面")
    r.p(
        "为增强交互分析能力，系统还实现了四个辅助页面：① 智能体 Agent（/agent）调用 /api/agent/chat 与 /api/agent/status，"
        "在多轮会话中按意图调用检索与统计工具，并支持清空会话；② 商品对比分析（/compare）通过 /api/products/search 检索候选商品，"
        "调用 /api/data/compare 并排对比两款商品的评分、评论量、风险分与月度趋势；"
        "③ 商品详情分析（/product）调用 /api/data/product/detail 展示单商品评论分布、风险维度与关联证据；"
        "④ 用户画像详情（/user）调用 /api/data/user/detail 与 /api/data/users/anomaly，展示单用户评论时间线、行为特征与异常候选上下文，"
        "与用户异常行为页面的“行为证据”抽屉形成互补。"
    )

    # ------------------------------------------------------------------ 7.3
    r.h2("7.3　系统测试")
    r.h3("7.3.1　数据完整性测试")
    r.p(
        "scripts/test_data_integrity.py 对数据层做了 13 项断言（行数、主键非空与唯一、review_id 哈希规则抽样复核、"
        "文本/评分缺失率、表间逐行对齐、边数、商品数、主图覆盖、图片 URL 非空），全部通过（13/13），结果见 2.4.4 节表 2-9。"
        "该测试用于每次数据回填或清洗后快速确认主数据没有被破坏。"
    )

    r.h3("7.3.2　接口冒烟测试")
    r.p(
        "scripts/smoke-test.sh 依次请求 21 个代表性接口（覆盖总览、用户风险、情感、趋势、聚类、可解释性、风险、图、实时预警与 Flink 指标、"
        "实时接入状态、实验列表、AI 状态、RAG 状态与商品搜索），校验响应中的 code 字段为 0。最近一次运行 21/21 通过，结果如表 7-4。"
        "此外，专项脚本对 35 个前端数据接口逐一探测，全部返回 code=0 且 data 非空。"
    )
    r.table(
        "表7-4　接口冒烟测试结果（21/21 通过）",
        ["序号", "接口", "结果", "返回内容摘要"],
        [
            ["1", "/data/overview", "PASS", "评论 494,476、商品 21,164、异常 77,590、重复 73,989、风险分布"],
            ["2", "/data/users/overview", "PASS", "475,101 用户 / 6 候选 / 0 高风险 / 473,179 证据不足"],
            ["3", "/data/sentiment/metrics", "PASS", "LR/NB 指标"],
            ["4", "/data/sentiment/bert", "PASS", "DistilBERT 微调 Accuracy/Macro-F1/AUC"],
            ["5", "/data/trend/metrics", "PASS", "四种模型 MAE/RMSE/WAPE"],
            ["6", "/data/clusters/metrics", "PASS", "K=4、轮廓系数 0.3417"],
            ["7", "/data/clusters/profile", "PASS", "4 个簇画像"],
            ["8", "/data/explain/trend", "PASS", "10 个特征重要性"],
            ["9", "/data/explain/sentiment", "PASS", "120 个词权重"],
            ["10", "/data/explain/kmeans", "PASS", "4×9 簇中心"],
            ["11", "/data/risk/top", "PASS", "高风险商品列表"],
            ["12", "/data/graph/overview", "PASS", "节点、社区、社区风险"],
            ["13", "/data/alerts", "PASS", "最近 30 条告警"],
            ["14", "/data/alerts/stats", "PASS", "全量累计类型/等级/趋势/Top 对象"],
            ["15", "/data/flink/stats", "PASS", "Flink 事件数、窗口数、吞吐与延迟"],
            ["16", "/stream/status", "PASS", "Kafka 地址、topic 与上报总数"],
            ["17", "/stream/live/status", "PASS", "Wikimedia 实时流运行状态、计数与速率"],
            ["18", "/experiments", "PASS", "实验清单与指标"],
            ["19", "/ai/status", "PASS", "AI 模型状态"],
            ["20", "/rag/status", "PASS", "索引计数与向量覆盖率"],
            ["21", "/rag/products/search?q=radio", "PASS", "商品搜索候选"],
        ],
        font_size=8,
        col_align=["c", "l", "c", "l"],
    )

    r.h3("7.3.3　页面浏览器测试")
    r.p(
        "使用 Playwright 无头浏览器（Chromium）逐页打开 18 个路由，记录页面文本长度、是否出现 pageerror 与 console.error，"
        "并对用户异常行为页面单独验证详情抽屉与图表渲染。测试结果为：18 个页面全部可正常渲染，0 个 JavaScript 运行时报错。"
        "页面检查结果如表 7-5 所示。"
    )
    r.table(
        "表7-5　页面浏览器检查结果（18/18 正常）",
        ["页面", "路由", "渲染结果", "JS 报错"],
        [
            ["系统总览", "/", "正常（指标卡、分布图）", "0"],
            ["评论统计分析", "/stats", "正常", "0"],
            ["评论异常检测", "/anomaly", "正常", "0"],
            ["评论情感分类", "/sentiment", "正常", "0"],
            ["近重复评论", "/duplicate", "正常", "0"],
            ["用户异常行为", "/users", "正常", "0"],
            ["用户—商品关系图", "/graph", "正常", "0"],
            ["商品风险评估", "/risk", "正常", "0"],
            ["商品 KMeans 分群", "/clusters", "正常", "0"],
            ["模型可解释性", "/explainability", "正常", "0"],
            ["商品趋势预测", "/trend", "正常", "0"],
            ["实时预警", "/alert", "正常", "0"],
            ["RAG 智能问答", "/rag", "正常（商品搜索、问答、证据）", "0"],
            ["Hive SQL 数据分析", "/sql", "正常（表清单、SQL 查询）", "0"],
            ["智能体 Agent", "/agent", "正常", "0"],
            ["商品对比分析", "/compare", "正常", "0"],
            ["商品详情分析", "/product", "正常", "0"],
            ["用户画像详情", "/user", "正常", "0"],
        ],
        font_size=8.2,
        col_align=["l", "l", "l", "c"],
    )

    r.h3("7.3.4　测试结论")
    r.p(
        "综合三类测试：① 数据层 13/13 通过，说明主数据行数、主键、哈希规则、缺失率、表对齐、边数与图片覆盖符合预期；"
        "② 接口层 21 个冒烟接口与 35 个数据接口均正常返回，未出现空数据或 500 错误；③ 页面层 18 个页面无 JavaScript 报错，"
        "关键页面（RAG、总览、风险、趋势）截图验证可看到真实数据与图片。测试仍以脚本冒烟与人工截图验证为主，"
        "尚未建立完整的 Scala 单元测试与自动化回归测试体系，这是后续工程化的改进方向。"
    )

    # ------------------------------------------------------------------ 7.4
    r.h2("7.4　结果分析与讨论")
    r.h3("7.4.1　主要分析结论")
    r.p("综合第 3～6 章的全部实验，可得出以下六条有数据支撑的结论：")
    r.p("（1）评论整体以好评为主，但低分绝对量大：4～5 星评论占 74.95%，1～2 星占 18.30%（90,508 条），5 星单项占 62.12%；验证购买比例 91.77%。低评分虽比例不高，但绝对量接近 9 万条，且 2022 年低评分率升至 22.2%，是风险线索的主要来源。")
    r.p("（2）异常、重复与风险呈“少数集中”特征：异常评论线索 77,590 条（15.69%）、近重复评论对 73,989 对（涉及 69,376 条评论）、用户异常候选 6 人（低/中风险，另 473,179 人证据不足）、高风险商品 3,354 个（15.85%）。")
    r.p("（3）情感分类在弱标签下表现良好但存在结构性误差：逻辑回归测试集 Accuracy 0.9396、Macro-F1 0.9107、AUC 0.9748，优于朴素贝叶斯（0.9071 / 0.8654 / 0.9438）；负面精确率 0.8081，说明“语气中性但星级低”的评论较难识别，测试集中有 4,886 条（7.25%）文本预测与评分不一致的样本，弱标签噪声是主要原因。预训练语言模型分支 DistilBERT 在 2,000 条训练 / 1,000 条测试子集上取得 Accuracy 0.9020、Macro-F1 0.8621、ROC-AUC 0.9645，与线性模型共用商品级隔离划分，呈现一致的能力边界。")
    r.p("（4）商品分群与趋势预测有参考价值但精度有限：KMeans 选择 K=4（轮廓系数 0.3417，seed 42/43/44 为 0.3417～0.3423），可区分“高负面反馈群”“高口碑稳定群”“高评论规模群”“长文本高互动群”；月度评论量预测中线性回归 RMSE 最低（2.449），但 WAPE（61.90%）与 persistence 基线（60.00%）接近，表明仅靠滞后特征难以准确预测评论量，且目标不是销量。")
    r.p("（5）图社区发现揭示了“巨型社区 + 星型小社区”结构：19,978 个社区中最大社区含 296,956 个节点（占 59.8%），社区 818（403 名用户、平均评分 1.98、低评分率 73.2%）等小社区值得业务关注；用户节点度 2～3 的群体中高风险用户比例（11.45%）明显高于度 1 群体（0.04%）。")
    r.p("（6）RAG 能够给出可核验的证据链，但检索质量仍有提升空间：四种检索模式 Hit@8 为 0.5556～0.6296（vec 最高 0.6296），MRR 为 0.3368～0.4204；引用准确率与抽取式忠实度均为 1.0，商品卡命中率 0.963、同一 ASIN 比例 0.9352，平均响应 1.35～2.14 秒。ASIN 精确查询表现最好（Hit@8=0.90），中文属性与品牌/对比查询偏弱。")

    r.h3("7.4.2　模型效果与应用价值")
    r.p(
        "从应用价值看，系统能支撑三类业务动作：① 人工复核优先级的排序——异常评论、近重复对、异常用户、高风险商品四级线索"
        "可直接导出为待复核清单，替代“全量人工抽看”；② 商家质量运营——高风险商品清单（3,354 个）与 risk_reason 可指导抽检、"
        "下架复审或客服预案；③ 业务自助分析——Hive SQL 工作台与 RAG 问答降低了非技术用户获取证据的门槛。"
    )
    r.p(
        "同时必须说明模型效果的边界：情感分类的标签由星级自动生成（4～5 星为正、1～2 星为负，3 星与 <20 字符样本剔除），"
        "其 0.9107 的 Macro-F1 衡量的是“用文本复现评分强弱”的能力，不能等同于对真实情感或虚假评论的识别准确率；"
        "商品风险分是六维代理指标的等权组合，未经真实故障/退货标签校验；用户异常分是基于行为特征的线索排序，在无真实标签与样本充分性约束下，本批数据高风险用户为 0、中/低风险候选各 3 人，不能作为“用户刷评”证据。"
    )

    r.h3("7.4.3　遇到的问题与解决方法")
    r.p("项目实施中遇到的主要技术问题与解决过程汇总于表 7-6（均为真实遇到的问题，部分已在代码注释、实验记录与提交日志中留痕）。")
    r.table(
        "表7-6　主要问题与解决过程",
        ["序号", "问题现象", "原因分析", "解决方法", "结果"],
        [
            ["1", "JDK 21 下 Hive SerDe / Spark 启动失败", "Hive 3.1.3 与 JDK 21 模块访问限制不兼容", "升级到 Spark 4.0.5（Scala 2.13）并补齐 JVM --add-opens 参数；无 Metastore 时提供 AMAZON_USE_HIVE=false 回退", "本机与 Docker 均可启动"],
            ["2", "Qdrant 向量库镜像拉取失败", "Docker Hub 在当前网络不可达", "改用 Lucene 9.11.1 原生 HNSW 向量检索 + BM25，同进程部署", "零外部依赖，检索可用"],
            ["3", "50 万评论全量向量化过慢（约 8.5 条/秒）", "CPU 上 FP32 ONNX 推理 + padding 浪费", "动态量化为 int8（体积由 133 MB 压缩为 32 MB，CPU 提速约 3 倍）+ 按长度排序分桶批推理 + 仅高价值证据向量化", "索引重建约 2～3 小时，向量覆盖 122,119 条（24.43%）"],
            ["4", "长时构建中途被环境终止", "索引无进度标记，重启只能从头建", "DONE 标记跳过已完成集合；评论按 review_id 集合断点续建；每 5000 条 commit", "两次中断后续建成功（最终 499,972 篇文档）"],
            ["5", "中文提问命中差；品牌+品类定位错商品", "中文虚词占 BM25 词位；商品定位取候选 top5 被长度截断", "QueryNormalizer 中英词表；商品定位采用全量 21,164 标题多词打分 + 标题前缀品牌加分；BM25 仅取 ASCII 词项", "产品卡命中率 0.963、ASIN 正确率 0.9352"],
            ["6", "趋势预测作业 Spark 4 报 UnboundRowEncoder", "UDF 参数为 Seq[Row] 的隐式行编码器无法绑定", "改用 SQL 数组函数 element_at/size/greatest 构造 lag/rolling 特征", "trend 作业 SUCCESS"],
            ["7", "Louvain 自检失败（两个团未分开）", "同步批量更新下节点互相迁移导致社区标签振荡", "把（原社区，目标社区）作为合并边，对社区小图求连通分量取最小标签", "自检通过，产出 19,978 个社区"],
            ["8", "不同模块 review_id 不一致；清洗后 review_id 丢失", "早期各作业自行生成 ID；23:06 的清洗去重覆盖了主数据且不携带 review_id", "统一为 ReviewId.sha256 规则；按清洗后数据重新回填 494,476 条；全量重跑统计/异常/重复/用户/图/风险/趋势/聚类/告警作业", "跨模块 ID 一致；13/13 数据检查通过"],
        ],
        font_size=7.5,
        col_align=["c", "l", "l", "l", "l"],
    )

    r.h3("7.4.4　局限与改进方向")
    r.p("（1）标签局限：异常检测、情感分类、商品风险评分均为无监督或弱标签（以星级代理情感），缺少人工逐条标注的“虚假评论/真实故障”真值。后续应抽样人工标注 500～1,000 条构建独立验证集，并报告人工复核的准确率与一致性（Kappa 等）。")
    r.p("（2）用户行为标签与样本充分性：没有真实刷评标签，且 99.60% 的用户仅有 1～2 条评论，只能标记为“证据不足”；其中可评估用户仅 1,922 人、异常候选 6 人（高风险 0 人）。样本充分性阈值（1～2 / 3～5 / 6～10 / ≥11）与四维权重为经验设定，尚未经人工标注验证最优性；后续需积累更长时间跨度的用户行为（浏览、购买、退货等）并开展人工抽样核查与阈值敏感性分析。")
    r.p("（3）实时数据源边界：Amazon 官方 PA-API 5.0 不提供评论正文，合规且稳定的 Amazon 实时评论流不可得；本系统采用 Wikimedia EventStreams 官方公开 SSE 实时流作为真实外部数据源（约 6～7 条/秒有效事件），按域名聚合编辑事件、用简易英文情感词典把文本映射为 1～5 星评分，仅用于验证实时链路与预警规则，不等同于 Amazon 真实评分或刷评标签；如实标注数据来源与口径，不宣称直连 Amazon 实时评论。")
    r.p("（4）RAG 质量：语义向量仅覆盖 24.43% 的高价值评论（其余仅 BM25）；评测集为 27 条规则弱标注（非人工标注）；RRF 在 k=60 下与 BM25 结果接近，重排模型（ms-marco）未带来提升；现有评论索引（499,972 篇）基于清洗前快照，而主数据已为 494,476 条，需按最新数据重建索引以保持 review_id 一致（约 2～3 小时，可断点续建）。")
    r.p("（5）风险评分：六维等权与 min-max 归一化为主观设定，未做敏感性分析；小样本商品（评论数 1～3 条）的比率放大导致部分高风险商品来自个别评论；后续可加平滑、设最小评论数门槛、做熵权/AHP 权重与权重扰动敏感性分析，并结合真实售后数据校验。")
    r.p("（6）趋势预测：月度评论量预测的 WAPE 约 60%～62%，且目标不是销量；后续可引入价格、促销、节假日、广告投放等外部特征，使用分层/集成模型并报告预测区间。")
    r.p("（6）数据与口径：数据仅覆盖 Amazon Electronics 类目、英文评论，且图片、价格等字段存在缺失；用户特征与商品特征以评论行为为主，缺少用户画像与商品属性；所有结论的推广需谨慎。")
    r.p("（7）工程与交付：Docker 全栈（backend/frontend/kafka/alert-worker）与 Kafka/Flink 重复回放的端到端验证需在具备 Docker 的机器上补测；自动化测试以数据完整性 13 项、接口冒烟 21 项与浏览器页面检查为主，尚未建立 Scala 单元测试与 CI 回归；Hive SQL 工作台首次打开需初始化 Spark 会话并统计各表行数，耗时约数十秒（后续可引入按需统计或缓存机制）。")
