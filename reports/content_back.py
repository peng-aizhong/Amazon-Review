# -*- coding: utf-8 -*-
"""参考文献与附录 A/B/C"""
from docx.shared import Pt
from docx_helpers import _set_run_font


def write(r):
    # ================================================================== 参考文献
    r.h1("参考文献")
    refs = [
        "[1] Hou Y, Li J, He Z, et al. Bridging Language and Items for Retrieval and Recommendation[J]. arXiv preprint arXiv:2403.03952, 2024.",
        "[2] Lewis P, Perez E, Piktus A, et al. Retrieval-Augmented Generation for Knowledge-Intensive NLP Tasks[C]//Advances in Neural Information Processing Systems 33 (NeurIPS 2020). Red Hook: Curran Associates, 2020: 9459-9474.",
        "[3] Liu F T, Ting K M, Zhou Z H. Isolation Forest[C]//Proceedings of the 8th IEEE International Conference on Data Mining (ICDM 2008). Pisa: IEEE, 2008: 413-422.",
        "[4] Blondel V D, Guillaume J L, Lambiotte R, et al. Fast unfolding of communities in large networks[J]. Journal of Statistical Mechanics: Theory and Experiment, 2008, 2008(10): P10008.",
        "[5] Cormack G V, Clarke C L A, Büttcher S. Reciprocal rank fusion outperforms Condorcet and individual rank learning methods[C]//Proceedings of the 32nd International ACM SIGIR Conference on Research and Development in Information Retrieval (SIGIR 2009). New York: ACM, 2009: 758-759.",
        "[6] Robertson S, Zaragoza H. The Probabilistic Relevance Framework: BM25 and Beyond[J]. Foundations and Trends in Information Retrieval, 2009, 3(4): 333-389.",
        "[7] Xiao S, Liu Z, Zhang Y, et al. C-Pack: Packaged Resources To Advance General Chinese Embedding[J]. arXiv preprint arXiv:2309.07597, 2023.",
        "[8] Nogueira R, Cho K. Passage Re-ranking with BERT[J]. arXiv preprint arXiv:1901.04085, 2019.",
        "[9] Zaharia M, Xin R S, Wendell P, et al. Apache Spark: a unified engine for big data processing[J]. Communications of the ACM, 2016, 59(11): 56-65.",
        "[10] Carbone P, Katsifodimos A, Ewen S, et al. Apache Flink: Stream and Batch Processing in a Single Engine[J]. Bulletin of the IEEE Computer Society Technical Committee on Data Engineering, 2015, 38(4): 28-38.",
        "[11] Kreps J, Narkhede N, Rao J. Kafka: a Distributed Messaging System for Log Processing[C]//Proceedings of the NetDB. 2011: 1-7.",
        "[12] 周志华. 机器学习[M]. 北京: 清华大学出版社, 2016.",
        "[13] 林子雨. 大数据技术原理与应用[M]. 3版. 北京: 人民邮电出版社, 2021.",
    ]
    for ref in refs:
        p = r.doc.add_paragraph()
        p.paragraph_format.first_line_indent = Pt(0)
        p.paragraph_format.line_spacing = 1.4
        run = p.add_run(ref)
        _set_run_font(run, "宋体", 10.5, False)

    # ================================================================== 附录 A
    r.h1("附录 A　核心代码清单")
    r.p("项目核心代码文件及规模如表 A-1 所示（行数以当前仓库实际文件为准）；完整源码随提交包一并提供，正文中仅摘录关键片段。")
    r.table(
        "表A-1　核心代码文件清单",
        ["序号", "文件名（相对路径）", "功能说明", "对应章节", "行数"],
        [
            ["1", "backend-springboot/.../service/CollectService.scala", "数据采集：流式 JSONL 两遍扫描、选品、特征聚合、Parquet 输出", "2.1", "473"],
            ["2", "backend-springboot/.../spark/ReviewIdBackfillJob.scala", "统一 review_id 回填/重算与校验报告", "2.2、2.4", "188"],
            ["3", "backend-springboot/.../util/ReviewId.scala", "全局统一 review_id 规则（sha256 + 消歧）", "2.4", "37"],
            ["4", "backend-springboot/.../spark/ReviewStatsJob.scala", "统计 5 张表（评分/文本/时间/商品/用户）", "3.1", "209"],
            ["5", "backend-springboot/.../spark/AnomalyDetectionJob.scala", "Z-Score + Isolation Forest 异常评论检测", "3.2", "259"],
            ["6", "backend-springboot/.../spark/DuplicateReviewJob.scala", "SHA1/SimHash/MinHash 近重复识别", "3.3", "253"],
            ["7", "backend-springboot/.../spark/UserAnomalyJob.scala", "带样本充分性约束的用户四维行为评分与解释", "3.4", "184"],
            ["8", "backend-springboot/.../spark/GraphCommunityJob.scala", "GraphX 构图 + Louvain 社区发现（含自检）", "4.2", "276"],
            ["9", "backend-springboot/.../spark/GraphRiskSummaryJob.scala", "社区/节点度风险汇总与混合社区", "4.2.3", "166"],
            ["10", "backend-springboot/.../spark/ProductRiskJob.scala", "六维商品风险评估与分级", "4.4", "170"],
            ["11", "backend-springboot/.../spark/ProductTrendJob.scala", "月度趋势预测（LR/RF/基线）", "4.5", "391"],
            ["12", "backend-springboot/.../spark/SentimentClassificationJob.scala", "情感分类（LR/NB）、权重与不一致样本", "5.1", "727"],
            ["13", "backend-springboot/.../spark/ProductKMeansJob.scala", "商品 KMeans 聚类、K 值评估与种子稳定性", "5.2", "279"],
            ["14", "backend-springboot/.../spark/ModelExplainabilityJob.scala", "KMeans 簇中心标准化解释", "5.3", "109"],
            ["15", "backend-springboot/.../streaming/ReplayProducer.scala", "统一 Kafka 生产者—历史回放适配（同 topic 与消息结构）", "2.5", "102"],
            ["16", "backend-springboot/.../streaming/FlinkAlertJob.scala", "Flink 5 秒窗口 + 1 秒触发 + 三级四类规则 + 滚动指标 + 去重", "2.5", "336"],
            ["17", "backend-springboot/.../rag/RagCorpusBuilder.scala", "商品/评论/分析三知识库 Lucene 索引构建（断点续建）", "6.2", "344"],
            ["18", "backend-springboot/.../rag/EmbeddingService.scala", "ONNX bge-small-en-v1.5 int8 推理 + 哈希回退", "6.2", "206"],
            ["19", "backend-springboot/.../rag/HybridRetriever.scala", "BM25 + KNN（过滤下推）+ RRF 混合检索", "6.4", "221"],
            ["20", "backend-springboot/.../rag/RagService.scala", "意图识别、商品定位、证据构建、回答生成", "6.3、6.5", "408"],
            ["21", "backend-springboot/.../rag/Reranker.scala", "cross-encoder 重排（ms-marco，可选）", "6.4.4", "90"],
            ["22", "backend-springboot/.../rag/QueryNormalizer.scala", "中英品类/属性查询词表与定位词提取", "6.3.2", "84"],
            ["23", "backend-springboot/.../rag/BertTokenizer.scala", "WordPiece 分词与句对编码", "6.2", "83"],
            ["24", "backend-springboot/.../controller/AnalysisController.scala", "35 个数据查询接口", "7.1", "628"],
            ["25", "backend-springboot/.../controller/RagController.scala", "RAG 问答/状态/搜索/构建接口", "6.7", "82"],
            ["26", "frontend/vue3-dashboard/src/views/RagChat.vue", "RAG 问答前端页面（商品搜索/上下文/证据表）", "7.2.7", "211"],
            ["27", "scripts/rag_eval.py", "RAG 评测集构建与四模式评测", "6.6", "409"],
            ["28", "scripts/test_data_integrity.py", "数据完整性 13 项自动化检查", "2.4.4、7.3", "114"],
            ["29", "backend-springboot/.../streaming/StreamProducer.scala", "统一 Kafka 生产者—共享写入封装与实时事件构造", "2.5", "68"],
            ["30", "backend-springboot/.../streaming/LiveStreamProducer.scala", "统一 Kafka 生产者—外部实时源接入（Wikimedia SSE，HN 备选）与速率统计", "2.5", "150"],
            ["31", "backend-springboot/.../controller/StreamIngestController.scala", "真实外部实时流启停与状态查询接口", "2.5、7.1", "112"],
            ["32", "python-algorithms/bert-finetune/train_sentiment.py", "DistilBERT 情感微调、ONNX 导出与指标评估", "5.1.5", "279"],
            ["33", "python-algorithms/bert-finetune/predict_mismatches.py", "不一致案例的 BERT 逐条推理与对照输出", "5.1.6", "55"],
        ],
        font_size=7.5,
        col_align=["c", "l", "l", "c", "c"],
    )
    # ================================================================== 附录 B
    r.h1("附录 B　运行环境与运行步骤")
    r.p("运行环境如表 B-1 所示；以下步骤以 Windows 本机（已验证）为主，Docker 部署同理（docker compose up -d）。")
    r.table(
        "表B-1　运行环境",
        ["项目", "版本/配置", "说明"],
        [
            ["操作系统", "Windows 11 x64（验证）/ Linux 容器（部署）", "D 盘数据目录约 58 GB 可用；Docker Compose 编排 5 个服务"],
            ["JDK / Scala", "OpenJDK 21.0.11 / Scala 2.13.16", "JAVA_HOME=D:\\jdk21\\jdk-21.0.11；启动需 --add-opens 参数（MAVEN_OPTS）"],
            ["计算框架", "Spark 4.0.5（local[*]）、Hive 3.1.3、Hadoop 3.x", "Hive Metastore :9083；无 Metastore 时 AMAZON_USE_HIVE=false"],
            ["流处理", "Kafka 3.9.1、Flink 1.20.0", "topic amazon-reviews-replay（3 分区）"],
            ["检索与模型", "Lucene 9.11.1、ONNX Runtime、bge-small-en-v1.5-int8、ms-marco-MiniLM-L-6-v2-int8", "模型目录 D:\\AmazonReviews\\models\\"],
            ["前端", "Node 22.23.4、Vue 3.5.13、ECharts 5.5.1、Vite 5.4.11", "npm run build 生成 dist，由后端 8085 端口托管"],
            ["Python", "Python 3.11.15（pyarrow、pandas、numpy、onnxruntime、torch）", "用于数据回填与评测脚本（D:\\python311\\python.exe）"],
        ],
        font_size=8.5,
        col_align=["l", "l", "l"],
    )
    r.p("运行步骤：")
    r.p("（1）准备数据：将 data/collect/processed（reviews_clean.parquet、review_text_features.parquet、product_metadata.parquet、user_product_edges.parquet、product_images.parquet 及特征 CSV）放到正确目录；如从零开始，运行 CollectService（或离线采集脚本）与 ReviewIdBackfillJob 生成带统一 review_id 的数据。")
    r.p("（2）启动元数据服务（可选）：docker compose -f docker/compose/hive-compose.yml up -d；本机无 Docker 时可跳过并设置环境变量 AMAZON_USE_HIVE=false。")
    r.p("（3）启动后端（:8085）：设置 JAVA_HOME=D:\\jdk21\\jdk-21.0.11，执行 cd backend-springboot && mvn spring-boot:run（或运行 start-project.ps1）；启动后访问 http://localhost:8085/api/rag/status 验证。")
    r.p("（4）构建前端：cd frontend/vue3-dashboard && npm install && npm run build；后端通过资源映射托管 dist，直接访问 http://localhost:8085 即可（开发模式可 npm run dev 用 5173 端口）。")
    r.p("（5）依次触发分析任务（也可通过 POST /api/jobs/run?job=xxx 触发）：按依赖顺序运行 review_stats、anomaly、duplicate、user_anomaly、louvain、graph_risk、risk、trend、sentiment、kmeans、explainability、rag_build、alert_ingest。")
    r.p("（6）模型微调与验证：执行 `D:/python311/python.exe python-algorithms/bert-finetune/train_sentiment.py --epochs 1 --export-onnx` 训练 DistilBERT 情感分类器并导出 int8 ONNX；执行 scripts/smoke-test.sh（21 项接口冒烟）、python scripts/test_data_integrity.py（13 项数据完整性检查）、python scripts/rag_eval.py build && run --mode rrf（RAG 评测）；浏览器逐页检查 18 个页面。")
    r.p("（7）可选实时链路：先启动本机 Kafka（`scripts/start_kafka.sh` 或 docker compose up -d kafka kafka-init）并创建 topic amazon-reviews-replay（3 分区），再启动 FlinkAlertJob（脚本 `scripts/start_flink_alert.sh` 或容器 alert-worker）；随后在 /alert 页面选择“历史回放（5 万条）”或“启动实时流（Wikimedia EventStreams）”，观察 flink_alert_stats.json 与页面告警，最后运行 alert_ingest 落表 flink_alerts。")
    r.p("（8）可选大模型问答：设置环境变量 LLM_API_KEY / LLM_API_BASE / LLM_MODEL 后重启后端；未配置时自动使用抽取式回答。")

    # ================================================================== 附录 C
    r.h1("附录 C　个人总结")
    r.p("以下为模板要求的个人总结框架（按 3 人小组，若实际人数不同请增删 C.2/C.3）。每位成员应结合自己的实际分工填写；括号内为建议要点，请替换为本人真实内容。")

    for idx, (cno, label, role_hint) in enumerate([
        ("C.1", "个人总结（一）", "数据采集与清洗、review_id 统一、Hive 表设计、统计与异常/近重复/用户异常检测（对应表 1-5 第一行）"),
        ("C.2", "个人总结（二）", "图分析与 Louvain、商品风险评估、趋势预测、情感分类、KMeans 与可解释性（对应表 1-5 第二行）"),
        ("C.3", "个人总结（三）", "RAG 问答、Kafka/Flink 实时预警、Web 可视化、系统测试与报告统稿/演示（对应表 1-5 第三行）"),
    ]):
        r.h2(f"{cno}　{label}")
        t = r.doc.add_table(rows=1, cols=4)
        try:
            t.style = "Table Grid"
        except Exception:
            pass
        vals = ["姓名：", "【待填】", "学号：", "【待填】"]
        for i, v in enumerate(vals):
            c = t.cell(0, i)
            c.text = ""
            run = c.paragraphs[0].add_run(v)
            run.font.size = Pt(10.5)
        r.p(f"（1）分工：{role_hint}。【请按本人实际承担的任务填写】")
        r.p("（2）承担的具体工作：【逐条列出完成的脚本/页面/表/文档与量化成果，例如“完成 CollectService 采集流程，产出 50 万条评论 Parquet；编写 ReviewIdBackfillJob 统一 494,476 条 review_id；参与调试 Louvain 自检与趋势作业的 Spark 4 兼容问题”】")
        r.p("（3）遇到的问题与解决办法：【按现象、原因、解决办法与验证结果写 1～2 个真实问题，例如 JDK21+Hive 启动失败、CPU 向量化过慢（int8 量化 3 倍提速）、Spark UnboundRowEncoder 等】")
        r.p("（4）收获与不足：【写出技术/工程能力上的收获（如 Spark 调优、跨模块数据一致性、检索系统）以及自身不足与改进计划】")
