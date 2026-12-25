# -*- coding: utf-8 -*-
"""封面、摘要、目录、第1章"""
from docx.enum.text import WD_ALIGN_PARAGRAPH
from docx.enum.table import WD_TABLE_ALIGNMENT
from docx.shared import Pt
from docx_helpers import _set_run_font


def _line(doc, text, size, name="黑体", bold=True, before=0, after=6):
    p = doc.add_paragraph()
    p.alignment = WD_ALIGN_PARAGRAPH.CENTER
    p.paragraph_format.space_before = Pt(before)
    p.paragraph_format.space_after = Pt(after)
    p.paragraph_format.first_line_indent = Pt(0)
    run = p.add_run(text)
    _set_run_font(run, name, size, bold)
    return p


def write(r):
    doc = r.doc

    # ======================= 封面 =======================
    _line(doc, "", 12, after=0)
    _line(doc, "佛山大学", 30, "黑体", True, before=20, after=18)
    _line(doc, "大数据项目工程实践", 22, "黑体", True, after=10)
    _line(doc, "项 目 报 告", 28, "黑体", True, after=40)

    cover_rows = [
        ("课程名称", "大数据项目工程实践"),
        ("项目名称", "电商评论可信度分析与商品质量风险预警系统"),
        ("副标题", "——基于 Spark / Hive / Flink 与 RAG 的 Amazon 电子产品评论大数据分析"),
        ("班　　级", "2023 级数据科学与大数据技术 1 班"),
        ("小组成员", "【姓名一（学号：待填）】"),
        ("", "【姓名二（学号：待填）】"),
        ("", "【姓名三（学号：待填）】"),
        ("指导教师", "【待填】"),
    ]
    t = doc.add_table(rows=len(cover_rows), cols=2)
    try:
        t.style = "Table Grid"
    except Exception:
        pass
    t.alignment = WD_TABLE_ALIGNMENT.CENTER
    for i, (k, v) in enumerate(cover_rows):
        for j, val in enumerate((k, v)):
            c = t.cell(i, j)
            c.text = ""
            para = c.paragraphs[0]
            para.alignment = WD_ALIGN_PARAGRAPH.CENTER if j == 0 else WD_ALIGN_PARAGRAPH.LEFT
            para.paragraph_format.first_line_indent = Pt(0)
            para.paragraph_format.space_before = Pt(3)
            para.paragraph_format.space_after = Pt(3)
            run = para.add_run(val)
            _set_run_font(run, "宋体", 12 if j == 0 else 11, j == 0)

    _line(doc, "", 12, after=12)
    _line(doc, "2026 年 12 月", 14, "宋体", False, before=30, after=0)
    r.page_break()

    # ======================= 摘　要 =======================
    _line(doc, "摘　　要", 16, "黑体", True, after=12)
    abstract = (
        "针对电商评论数据规模大、虚假与重复评论难甄别、商品质量风险难量化、业务人员难以直接使用分析结果等问题，"
        "本项目基于 Amazon Reviews 2023 公开数据集的电子产品子集（清洗后 494,476 条评论、21,164 个商品、475,101 名用户），"
        "设计并实现了一套“采集—存储—分析—建模—可视化—智能问答”一体化大数据分析系统。系统采用 HDFS/Hive 与 Parquet "
        "列式存储管理明细数据，以统一的内容哈希 review_id 贯通全部模块；使用 Spark SQL、Spark MLlib 与 GraphX 完成"
        "评论统计、Z-Score 与孤立森林（Isolation Forest）异常评论检测、SHA1/SimHash/MinHash 近重复识别、用户多维异常行为"
        "评分、Louvain 社区发现、六维商品质量风险评估、月度评论量趋势预测、情感分类、商品 KMeans 聚类与模型可解释性分析；"
        "使用 Kafka + Flink 实现真实外部流与历史回放的窗口预警及累计统计；使用 Lucene 9（BM25 + HNSW）"
        "与 ONNX Runtime（bge-small-en-v1.5，int8 量化）构建商品、评论、分析三类知识库，实现带证据编号与原文引用的 RAG 智能问答；"
        "使用 Spring Boot 3 与 Vue 3 + ECharts 实现 18 个可视化页面与 35 个数据接口。"
        "实验结果表明：情感分类逻辑回归测试集 Accuracy 达 0.9396、Macro-F1 达 0.9107、AUC 达 0.9748，优于朴素贝叶斯基线；"
        "基于 distilbert-base-uncased 的预训练语言模型微调分支在 2,000 条训练 / 1,000 条测试子集上取得 "
        "Accuracy 0.9020、Macro-F1 0.8621、AUC 0.9645，并导出为 int8 ONNX 推理模型；"
        "识别异常评论线索 77,590 条（15.69%）、近重复评论对 73,989 对、用户异常候选 6 人（低/中风险，另 473,179 人证据不足）、"
        "高风险商品 3,354 个（15.85%）；四种检索模式的 Hit@8 为 0.5556～0.6296，引用准确率与抽取式忠实度均为 1.0；"
        "上述结果说明，该架构能够在无真实标签的条件下给出可解释、可复核的异常线索与风险排序。"
    )
    r.p(abstract)
    p = doc.add_paragraph()
    p.paragraph_format.first_line_indent = Pt(24)
    p.paragraph_format.space_before = Pt(6)
    run = p.add_run("关键词：")
    _set_run_font(run, "宋体", 12, True)
    run2 = p.add_run("大数据分析；Spark；异常检测；图计算；情感分类；RAG；数据可视化")
    _set_run_font(run2, "宋体", 12, False)
    r.page_break()

    # ======================= 目　录 =======================
    _line(doc, "目　　录", 16, "黑体", True, after=10)
    r.toc()
    r.page_break()

    # ======================= 第1章 =======================
    r.h1("1　项目背景与需求分析")

    r.h2("1.1　项目背景")
    r.p(
        "随着电子商务平台的长期运营，商品评论已成为消费者购买决策、平台商家经营和政府市场监管的重要信息来源。"
        "用户生成内容（UGC）体量巨大、维度丰富，既包含评分、标题、正文、有用票数、是否验证购买等结构化信息，也隐含"
        "着对商品质量、物流、包装、使用体验的细粒度评价。以本项目采用的 Amazon Reviews 2023 数据集为例，"
        "该数据集包含 5.715 亿条评论、4,819 万个商品，覆盖 33 个商品类目，时间跨度从 1996 年至 2023 年 9 月[1]。"
        "海量评论在带来信息价值的同时，也带来了三个现实难题：一是数据规模远超单机文本处理与关系型数据库的承载能力；"
        "二是评论中混有模板化、重复刷屏、极端情绪和异常评分模式，人工审阅无法覆盖；三是仅凭单条评分难以判断"
        "商品是否存在持续性的质量风险。"
    )
    r.p(
        "从研究现状看，面向虚假评论与异常行为的治理已有较多工作：Liu 等人提出的孤立森林（Isolation Forest）"
        "能够在不依赖标签的情况下识别孤立样本[3]；"
        "Blondel 等人提出的 Louvain 算法可在近线性时间内完成社区发现[3]；在信息检索方面，BM25 概率相关性框架[6]、"
        "倒数排名融合 RRF[6] 以及基于预训练语言模型的句向量与重排模型[7][9]，为“用自然语言提问并给出可核验证据”的"
        "检索增强生成（RAG）范式[2]提供了技术基础。将上述方法串联为一条完整的数据分析链路，并在同一份数据上完成"
        "离线统计、AI 建模、可解释分析与 Web 可视化，是本项目的核心实践目标。"
    )
    r.p(
        "传统单机方式难以应对本项目的处理需求：50 万条评论与 2.1 万个商品的关联统计、文本相似度计算、图社区发现与"
        "多维风险评分，若使用单机 Excel 或 Python 脚本，计算耗时长且无法稳定复现；而 Spark 以统一的内存计算引擎"
        "把 SQL、机器学习与图计算整合在同一运行时中[9]，Hive 提供类 SQL 的元数据与外部表管理[13]，Flink 提供"
        "基于事件时间与水位线的流式窗口计算[10]，Kafka 负责历史数据的回放缓冲[11]。因此，本项目选择“HDFS + Hive + "
        "Spark + Kafka/Flink + Spring Boot/Vue”的大数据技术栈，并引入 RAG 智能问答作为面向业务人员的自然语言入口。"
    )

    r.h2("1.2　需求分析")
    r.h3("1.2.1　业务目标与拟解决的问题")
    r.p("本项目要解决以下六个具体问题，每个问题均对应可验收的分析任务、结果表或页面：")
    r.p("（1）评论数据如何“拿得到、存得下、管得住”：需要从公开数据集流式采集电子产品评论与商品元数据，完成字段规范化、内容去重与全局唯一标识（review_id）生成，并以列式存储与 Hive 外部表形式提供 SQL 访问能力。")
    r.p("（2）多维度统计分析如何自动化：需要按评分档位、时间（月/年）、文本长度、商品、用户长尾等维度输出统计指标，为异常检测、风险评估和趋势预测提供基线。")
    r.p("（3）如何发现可疑评论与异常用户：需要在无真实标签的条件下，从单条评论（Z-Score + Isolation Forest）、评论间（SHA1/SimHash/MinHash 近重复）、用户侧（多维行为评分）与社区侧（用户—商品图社区发现）四个层次给出可疑线索。")
    r.p("（4）商品质量风险如何量化：需要把异常评论比例、近重复评论比例、异常用户比例、低评分率、评分方差、评论突增等六个维度融合成可排序的风险分与风险等级，并给出可解释的风险原因字段。")
    r.p("（5）业务趋势如何判断：需要以商品月度评论量为目标构造滞后特征，对比 persistence、MA3、线性回归、随机森林等模型，量化误差并解释特征贡献，同时明确“月度评论量不等于销量或需求”的口径边界。")
    r.p("（6）业务人员如何“用起来”：需要提供覆盖统计、异常、重复、用户、图、风险、趋势、情感、分群、可解释性、实时预警、RAG 问答的 Web 可视化页面，以及支持中文自然语言提问、返回证据原文与编号的智能问答入口。")

    r.h3("1.2.2　功能需求")
    r.p("依据上述业务目标，将系统拆分为 15 项功能需求（F01～F15），如表 1-1 所示。每项功能均在后续章节有对应的实现、结果表、接口或页面。")
    r.table(
        "表1-1　功能需求清单",
        ["编号", "功能模块", "功能描述", "优先级"],
        [
            ["F01", "数据采集", "流式读取 Electronics 评论与元数据，按选品规则抽取 50 万条评论并落盘", "高"],
            ["F02", "数据预处理", "字段规范化、内容去重、统一 review_id、派生文本/用户/商品/日级特征", "高"],
            ["F03", "数据存储", "Parquet 列式存储、Hive 外部表注册与 SQL 查询、结果表统一管理", "高"],
            ["F04", "统计分析", "评分分布、文本特征、时间趋势、Top 商品、用户长尾等统计", "高"],
            ["F05", "异常评论检测", "Z-Score 与孤立森林（Isolation Forest）无监督异常打分与分级", "高"],
            ["F06", "近重复评论识别", "SHA1 精确重复、SimHash 分段 LSH、MinHash-LSH 三种相似判定", "中"],
            ["F07", "用户异常行为", "评论频率、短间隔突发、评分模式等多维行为评分与等级划分", "中"],
            ["F08", "关系图与社区发现", "GraphX 构图、Louvain 社区发现、社区级风险汇总", "中"],
            ["F09", "商品质量风险评估", "六维加权风险评分与低/中/高三级风险分层", "高"],
            ["F10", "趋势预测", "月度评论量滞后特征回归，对比 persistence/MA3/LR/RF 四种模型", "中"],
            ["F11", "评论情感分类", "基于评分弱标签的二分类模型（逻辑回归、朴素贝叶斯与 DistilBERT 微调）", "高"],
            ["F12", "商品分群与可解释性", "KMeans 分群与轮廓系数选 K；特征权重/重要性/簇中心解释", "中"],
            ["F13", "实时预警", "Kafka 历史回放 + Flink 事件时间窗口 + 四类预警规则", "中"],
            ["F14", "RAG 智能问答", "商品/评论/分析三知识库混合检索，带证据编号与原文引用的问答", "中"],
            ["F15", "可视化与任务调度", "15 个 Web 页面、35 个数据接口、14 类 Spark 作业一键触发", "高"],
        ],
        font_size=8.5,
        col_align=["c", "l", "l", "c"],
    )

    r.h3("1.2.3　非功能需求")
    r.p("非功能需求围绕数据规模、响应性能、可靠性、结果一致性、可复现性与安全性提出，指标均可度量，如表 1-2 所示。")
    r.table(
        "表1-2　非功能需求",
        ["需求类别", "指标", "要求（设计目标）", "本项目实测/实现方式"],
        [
            ["数据规模", "原始记录数", "不少于 10,000 条", "50 万条评论；清洗后 494,476 条；21,164 个商品、475,101 名用户"],
            ["性能", "页面常规查询", "≤ 2 s", "多数接口 0.1～2.6 s；RAG 问答平均 1.35～2.14 s"],
            ["可靠性", "任务失败可重跑", "失败可重跑且结果不重复写入", "结果表按 batch_id 覆盖写；Lucene 索引带 DONE 标记与断点续建"],
            ["一致性", "跨模块 ID 一致", "同一评论在各模块可关联", "统一 review_id = sha256(user_id‖parent_asin‖timestamp‖title‖text)"],
            ["可复现性", "随机过程可控", "固定种子可复现", "KMeans seed=42（并测 43/44）、Isolation Forest seed=42、用户异常置信分层与分位数归一化阈值"],
            ["可维护性", "任务调度", "作业可异步排队、状态可查", "JobsController 线程池（2 并发）+ /api/jobs/status；14 类作业"],
            ["安全性", "密钥管理", "不落库、不入仓", "LLM_API_KEY 仅通过环境变量注入；.env 已加入 .gitignore"],
            ["易用性", "自然语言交互", "无需了解 ASIN 即可提问", "商品名搜索点选、多轮上下文指代、中文问题自动补英文检索词"],
        ],
        font_size=8.5,
        col_align=["c", "l", "l", "l"],
    )

    r.h3("1.2.4　数据需求")
    r.p(
        "本项目所需数据为 Amazon Reviews 2023 数据集的 Electronics 子集，属于 McAuley Lab 公开发布的学术数据集[1]，"
        "通过 HuggingFace 镜像获取，不涉及抓取真实用户隐私数据，符合公开学术数据的使用约定。数据需求包括："
        "评论明细（评分、标题、正文、父 ASIN、用户 ID、时间戳、有用票数、是否验证购买等）、商品元数据"
        "（标题、类别、平均评分、评分数、特点、描述、价格、店铺、类目、详情）、以及商品图片（共 106,054 条图片记录，"
        "覆盖 21,145 个商品，含主图与多角度图 URL）。数据规模为 50 万条评论（清洗去重后 494,476 条）、2.1 万个商品、"
        "47.5 万名用户；时间跨度为 1999-12-08 至 2023-09-09；数据以静态批量方式提供，清洗后补充派生特征表用于统计与建模；"
        "评论数据中的文本字段语言为英文，业务提问为中文，需要在检索链路中完成中英文查询规范化。"
    )

    r.h2("1.3　技术路线")
    r.h3("1.3.1　总体技术架构")
    r.p(
        "系统采用五层分层架构：① 数据采集层：基于 Scala/JDK HttpClient 从 HuggingFace 镜像流式读取评论与元数据 JSONL，"
        "抽取入选评论、生成 review_id，并恢复商品图片记录；② 存储层：以 Parquet（Snappy 压缩）保存清洗后的明细与特征，"
        "通过 Hive 外部表与 Spark 临时视图（LocalCatalog）对外提供统一 SQL 访问，分析结果按表名落地到 data/analysis/ 目录；"
        "③ 计算与分析层：Spark 承担统计、异常检测、近重复、带样本充分性约束的用户行为评分、GraphX 社区发现、风险评估、趋势预测与 ML 建模，"
        "Kafka + Flink 承担历史评论回放与实时窗口预警；④ AI 建模层：Spark MLlib 的 LogisticRegression / NaiveBayes / "
        "KMeans / RandomForest、GraphX 社区发现、ONNX Runtime 驱动的 bge-small-en-v1.5 句向量与交叉编码器重排；"
        "⑤ 应用展示层：Spring Boot 3 提供 REST 接口，Vue 3 + ECharts 实现 15 个可视化页面，RAG 问答模块基于 Lucene 9 "
        "（BM25 + HNSW）完成混合检索与证据引用。数据流为：采集与清洗 → 存储与分析 → 模型输出表 → REST 接口 → 浏览器图表 / 问答。"
    )
    r.figure("1-1", "系统总体技术架构图", "分层绘制采集层、存储层、计算与分析层、AI 建模层、应用展示层，并在各层标注具体技术栈（可用 draw.io / Visio 自绘）。")

    r.h3("1.3.2　技术选型与理由")
    r.p("技术选型按照“与数据管道同栈、可复现、低外部依赖”的原则确定，并对关键环节对比了替代方案，如表 1-3 所示。")
    r.table(
        "表1-3　技术选型与理由",
        ["环节", "选用技术", "版本", "选型理由（含替代方案对比）"],
        [
            ["数据存储", "HDFS + Hive + Parquet", "Hive 3.1.3", "列式压缩、按列扫描，适合宽表与聚合查询；Hive 外部表与 Spark SQL 共享元数据；相比 CSV 存储与检索更快"],
            ["批处理分析", "Spark SQL / MLlib / GraphX", "4.0.5（Scala 2.13）", "内存计算统一引擎，SQL、机器学习与图计算同栈，避免数据在系统间搬移；相比 MapReduce 迭代计算更快、代码量更小[9]"],
            ["流处理", "Kafka + Flink", "Kafka 3.9.1 / Flink 1.20.0", "Flink 原生事件时间、水位线与状态 Checkpoint，适合 10 秒滚动窗口；Kafka 作为历史回放缓冲区[10][12]"],
            ["语义向量与检索", "Lucene 9（BM25 + HNSW）+ ONNX Runtime（bge-small-en-v1.5）", "Lucene 9.11.1 / 384 维", "在当前环境 Docker Hub 无法拉取 Qdrant 镜像，改用 Lucene 原生 HNSW 向量检索，与后端同进程、零外部服务；句向量采用 BGE 小型英文模型 int8 量化，CPU 可承受[7]"],
            ["重排（对比）", "cross-encoder ms-marco-MiniLM-L-6-v2（ONNX int8）", "—", "用于验证“RRF 之后再做交叉编码器重排”的增益，实验显示未超过 RRF，默认关闭；重排思想参考 Nogueira & Cho[9]"],
            ["Web 前后端", "Spring Boot + Vue 3 + ECharts", "3.2.0 / 3.5.13 / 5.5.1", "前后端分离，ECharts 支持折线、柱状、热力、关系图等；后端统一托管前端构建产物，单端口 8085 演示"],
            ["部署与运维", "Docker Compose / Windows 本机", "Compose v2", "多服务（backend、frontend、kafka、alert-worker）一键编排；无 Docker 时支持 AMAZON_USE_HIVE=false 纯本机运行"],
        ],
        font_size=8,
        col_align=["l", "l", "l", "l"],
    )

    r.h3("1.3.3　开发与运行环境")
    r.p("项目开发与验证均在下列环境中完成，版本号以 pom.xml、package.json 与运行日志为准，如表 1-4 所示。")
    r.table(
        "表1-4　开发与运行环境",
        ["类别", "配置说明"],
        [
            ["开发/验证终端", "Windows 11 x64，8 逻辑核 CPU，16 GB 内存；数据目录位于 D 盘（约 58 GB 可用空间）"],
            ["JDK / Scala", "OpenJDK 21.0.11（Temurin）；Scala 2.13.16"],
            ["大数据计算", "Apache Spark 4.0.5（local[*]）；Hive 3.1.3（Metastore :9083，Docker）；Hadoop 3.x（HDFS）"],
            ["流处理组件", "Apache Kafka 3.9.1（KRaft 单节点，消息 topic 3 分区）；Apache Flink 1.20.0"],
            ["检索与模型推理", "Lucene 9.11.1；ONNX Runtime（bge-small-en-v1.5 int8 384 维、ms-marco-MiniLM-L-6-v2 int8、DistilBERT 微调 int8）；PyTorch 2.6.0 + Transformers"],
            ["后端与前端", "Spring Boot 3.2.0；Vue 3.5.13 + Vue Router 4.5.0 + ECharts 5.5.1 + Axios 1.7.9；Vite 5.4.11；Node 22.23.4"],
            ["Python 环境", "Python 3.11.15（pyarrow、pandas、numpy、scikit-learn、onnxruntime、torch、transformers、safetensors）"],
            ["容器化", "Docker Compose：backend、frontend、kafka、kafka-init、alert-worker（镜像基于 maven:3.9-eclipse-temurin-21 与 eclipse-temurin:21-jre）"],
            ["浏览器", "Chrome / Edge（Playwright 无头浏览器逐页验证 18 个页面）"],
        ],
        font_size=8.5,
        col_align=["c", "l"],
    )

    r.h2("1.4　项目分工")
    r.p("小组成员按“数据链路—建模分析—系统展示与文档”三类工作交叉配合，每人承担与章节对应的实质性任务，分工如表 1-5 所示（姓名与学号请在提交前替换为实际信息）。")
    r.table(
        "表1-5　小组成员分工",
        ["姓名", "学号", "承担任务", "对应章节"],
        [
            ["【姓名一】", "【学号待填】", "数据采集与清洗、review_id 统一、Hive 表设计、统计与异常/近重复/用户异常检测", "2.1–2.5、3.1–3.4"],
            ["【姓名二】", "【学号待填】", "图分析与社区发现、商品风险评估、趋势预测、情感分类、KMeans 与可解释性", "4.1–4.4、5.1–5.3"],
            ["【姓名三】", "【学号待填】", "RAG 智能问答、实时预警联调、Web 可视化、系统测试、报告统稿与演示", "2.5、6、7、8"],
        ],
        font_size=9,
        col_align=["c", "c", "l", "c"],
    )

    r.h2("1.5　报告组织结构")
    r.p("全文共 8 章：第 1 章说明项目背景、需求与技术路线；第 2 章说明数据采集、预处理、分布式存储与一致性设计；第 3 章说明评论统计分析、异常评论检测、近重复识别与用户异常行为；第 4 章说明用户—商品图、Louvain 社区发现、商品风险评估与趋势预测；第 5 章说明情感分类、商品 KMeans 聚类与模型可解释性；第 6 章说明 RAG 智能问答系统的知识库、检索、生成与评测；第 7 章说明 Web 可视化系统、系统测试与结果讨论；第 8 章总结项目完成情况、特色与不足。参考文献、核心代码清单、运行环境与步骤、个人总结见附录。")
