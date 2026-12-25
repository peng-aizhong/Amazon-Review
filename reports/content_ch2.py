# -*- coding: utf-8 -*-
"""第2章 数据采集、预处理与分布式存储"""


def write(r):
    r.h1("2　数据采集、预处理与分布式存储")
    r.p(
        "本章依次说明数据来源、清洗与特征构造、存储方式以及跨模块一致性设计。"
        "每一小节均给出真实的数据规模、字段结构或校验结果；文中标注“截图占位”的位置用于插入实际运行截图，"
        "其余数字均来自本项目实际运行产物（data/collect/processed、data/analysis 与 experiments 目录）。"
    )

    # ------------------------------------------------------------------ 2.1
    r.h2("2.1　数据获取与数据集说明")
    r.h3("2.1.1　数据来源与采集方法")
    r.p(
        "数据来源为 Amazon Reviews 2023 数据集（McAuley Lab 发布，HuggingFace 仓库 McAuley-Lab/Amazon-Reviews-2023），"
        "选取其中的 Electronics 类目。该数据集共 5.715 亿条评论、4,819 万个商品、33 个类目，时间跨度 1996 年至 2023 年 9 月[1]。"
        "本项目使用其评论原始文件（Electronics.jsonl）与商品元数据文件（meta_Electronics.jsonl），所有数据均为公开学术数据，"
        "不涉及爬取个人隐私内容。"
    )
    r.p(
        "采集由 Scala 编写的采集服务（CollectService，473 行）完成，采用“两遍流式扫描 + 选品”的策略：第一遍逐行解析 JSON 统计"
        "每个 parent_asin 的评论数；随后按“评论数 ≤ 5000、按 SHA1(parent_asin) 稳定排序后累加至 500,000 条”的规则确定入选商品；"
        "第二遍再次流式读取评论文件，抽取入选商品的评论文本、评分、时间、有用票数、验证购买标记等字段，同时聚合出用户、商品、"
        "日级特征，并将原始 JSONL 与处理后 Parquet/CSV 落盘。整个流程使用 JDK HttpClient 断点流式读取（优先 hf-mirror 镜像、"
        "失败回退官方源），避免一次性把文件读入内存。"
    )
    r.p(
        "采集产出为：评论 500,000 条（规范化去重后 494,476 条）、商品 21,164 个、独立用户 475,101 名；此外恢复了 106,054 条"
        "商品图片记录（覆盖 21,145 个商品，含主图与多角度图）。图片恢复脚本依据商品详情中的图片 URL 列表逐商品重建 "
        "product_images.parquet，并在采集阶段与商品元数据一并落盘，供 RAG 商品卡和前端缩略图使用。"
    )
    r.p(
        "需要说明的是，本数据集中的每一条评论在采集阶段最初没有独立主键，因此由采集服务与后续的统一脚本按"
        "“user_id ‖ parent_asin ‖ timestamp ‖ title ‖ text”计算 SHA-256 作为 review_id；若存在内容完全相同的记录，"
        "从第 2 条起在哈希后追加 _2、_3 进行消歧。该规则在第 2.4 节详细说明，并被统计、异常、近重复、风险评估、RAG 等所有模块共用。"
        "采集核心逻辑如代码 2-1 所示。"
    )
    r.code(
        "代码2-1　数据采集核心代码（CollectService 节选）",
        "// 第一遍：流式统计每个 parent_asin 的评论数\n"
        "streamJsonl(ReviewPath, \"评论数据第一遍\") { node =>\n"
        "  val p = node.path(\"parent_asin\").asText(\"\")\n"
        "  if (p.nonEmpty) counts(p) = counts.getOrElse(p, 0) + 1\n"
        "}\n"
        "// 选品：评论数 <= 5000 的商品按 SHA1(parent_asin) 稳定排序，累加至 500,000 条\n"
        "val selected = counts.filter(_._2 <= 5000).toSeq.sortBy { case (a, _) => sha1Hex(a) }\n"
        "  .scanLeft((0L, Set.empty[String])) { case ((acc, set), (a, c)) =>\n"
        "      (acc + c, if (acc < 500000) set + a else set) }.takeWhile(_._1 <= 500000)\n"
        "// 第二遍：抽取字段 + 统一 review_id（相同内容追加 _2/_3 消歧）\n"
        "val rid = makeReviewId(userId, parent, ts, title, text)   // sha256(user||parent||ts||title||text)\n"
        "reviewRows += Row(rid, rating, title, text, asin, parent, userId, ts, date, helpful, verified)",
    )
    r.figure("2-1", "数据采集运行截图", "采集脚本/服务运行界面（终端输出或日志），应能看清采集进度、评论条数（500,000）与商品数（21,164）等统计。")

    r.h3("2.1.2　数据字段说明")
    r.p("清洗后的评论明细表共有 11 个字段（含新增的 review_id），字段含义、数据类型与示例值如表 2-1 所示；商品元数据表另有 parent_asin、title、main_category、average_rating、rating_number、features、description、price、store、categories、details 等 11 个字段。其中 21,164 个商品中有 7,006 个带价格字段，其余为空值属源数据缺失而非采集失败。")
    r.table(
        "表2-1　原始评论数据字段说明",
        ["序号", "字段名", "类型", "含义", "示例值", "可为空"],
        [
            ["1", "review_id", "string", "全局唯一评论标识（sha256 内容哈希）", "aeb080028b0477af…（64 位）", "否"],
            ["2", "rating", "double", "评论星级评分（1～5）", "2.0", "否"],
            ["3", "title", "string", "评论标题", "Very Disappointing", "否"],
            ["4", "text", "string", "评论正文（规范化后）", "Very very slow processor…", "否*"],
            ["5", "asin", "string", "变体 ASIN", "B00L49X8E6", "否"],
            ["6", "parent_asin", "string", "商品父 ASIN（商品主键）", "B00L49X8E6", "否"],
            ["7", "user_id", "string", "评论用户匿名 ID", "AHITBJSS7KYUBVZPX7M2WJCOIVKQ", "否"],
            ["8", "timestamp", "bigint", "评论时间（Unix 毫秒时间戳）", "1432345403000", "否"],
            ["9", "review_date", "string", "评论日期（UTC，yyyy-MM-dd）", "2015-05-23", "否"],
            ["10", "helpful_vote", "bigint", "觉得有用的票数", "0", "否"],
            ["11", "verified_purchase", "boolean", "是否为验证购买", "true", "否"],
        ],
        font_size=8,
        col_align=["c", "l", "c", "l", "l", "c"],
    )
    r.p("注：* text 缺失记录共 490 条（占 0.10%），统一置为空串后保留，不参与文本特征计算与检索索引；其余字段无缺失。", indent=True, size=10.5)

    r.h3("2.1.3　原始数据样例")
    r.p("从清洗前的评论明细中抽取前 5 条（为便于排版，review_id 与 user_id 仅展示前 16/12 位，text 截断展示）如表 2-2 所示。")
    r.table(
        "表2-2　原始数据样例（前 5 条）",
        ["review_id（前16位）", "rating", "title", "text（截断）", "parent_asin", "user_id（前12位）", "review_date", "helpful"],
        [
            ["aeb080028b0477af", "2.0", "Very Disappointing", "Very very slow processor. Disappointing.", "B00L49X8E6", "AHITBJSS7KYU", "2015-05-23", "0"],
            ["0ba0be955849084c", "5.0", "Good charger", "Hopefully theses last longer that the la…", "B0BWNQZT64", "AGPR2UDFIJJC", "2023-02-02", "1"],
            ["2ee2b94b9e5b98f3", "5.0", "Charging cord for ipod.", "Needed a new cord. And it works.", "B09JNRLN4W", "AHLC5H2CEWSA", "2022-04-13", "0"],
            ["6fa69215b51868aa", "5.0", "Yay! We can use the WII again!", "Bought a new TV for the family room and…", "B071WRSYML", "AFGUPTDFAWOH", "2018-12-09", "0"],
            ["5fadbf0d49e24f56", "5.0", "IT WORKS AS ADVERTISED", "THIS IS A SMALL SLEEK MOUSE THAT DOES A…", "B00EQ94566", "AFIWYBPRAGQI", "2020-07-06", "0"],
        ],
        font_size=7.5,
        col_align=["l", "c", "l", "l", "l", "l", "c", "c"],
    )

    # ------------------------------------------------------------------ 2.2
    r.h2("2.2　数据预处理")
    r.h3("2.2.1　数据质量分析")
    r.p(
        "预处理以“先诊断、再处理”为原则：对评论明细逐字段统计缺失、重复、越界、不平衡与口径不一致问题，"
        "判断依据与处理动作汇总于表 2-3。原始 500,000 条记录经文本规范化（压缩连续空白、去首尾空白）后，"
        "发现 5,524 条与既有记录内容完全相同（涉及 4,638 组重复），占比 1.10%；评论文本缺失 490 条（0.10%）；"
        "评分全部在 1～5 范围内、无缺失；日期由时间戳统一派生，跨度 1999-12-08 至 2023-09-09；"
        "评分分布明显偏正（5 星占 62.12%、2 星仅 5.26%），需要在建模阶段做类别权重处理；"
        "另外，同一用户对同一商品可能有多条评论，按（user_id, parent_asin）去重后得到 494,031 条唯一边，图形计算按该口径构图。"
    )
    r.table(
        "表2-3　数据质量检查与处理",
        ["检查项", "涉及字段", "问题数量", "占比", "处理方式"],
        [
            ["文本缺失", "text", "490", "0.10%", "置为空串并保留记录；文本特征计算与检索索引按非空过滤"],
            ["完整内容重复", "全字段", "5,524", "1.10%", "文本规范化后按 (user_id, parent_asin, timestamp, title, text) 判重，保留首条"],
            ["评分缺失/越界", "rating", "0", "0", "校验取值范围 1～5，无异常记录"],
            ["时间缺失/异常", "timestamp、review_date", "0", "0", "由毫秒时间戳统一派生 review_date；日期范围合法"],
            ["类别不平衡", "rating", "—", "5 星 62.12% / 2 星 5.26%", "建模采用训练集逆频率类别权重 class_weight"],
            ["用户—商品重复", "user_id + parent_asin", "494,476 行评论归并为 494,031 条唯一边", "0.09%", "图计算按唯一边构图，边权 = 同一用户对同一商品的评论次数"],
        ],
        font_size=8.5,
        col_align=["l", "l", "c", "c", "l"],
    )

    r.h3("2.2.2　数据清洗")
    r.p(
        "数据清洗包含四类动作：① 文本规范化：仅压缩连续空白、去除首尾空白，保留原有大小写（大写比例本身是异常检测和情感分类的特征，"
        "因此不做小写化覆盖）；② 缺失处理：text 缺失统一置空串，title 缺失置空串，数值字段由后续特征计算默认 0；"
        "③ 重复处理：按业务键 + 全文判重保留首条，清洗过程保留 _backup 备份目录以支持回滚；④ 主键统一：按 2.4.1 节统一规则生成 review_id，"
        "保证同一条评论在统计、异常、重复、RAG 等所有模块中拥有相同标识，可跨模块回查。清洗核心代码如代码 2-2 所示。"
    )
    r.code(
        "代码2-2　数据清洗与 review_id 统一（Scala / Spark 节选）",
        "// 1) 缺失值与文本规范化：空串替代，压缩连续空白，保留大小写\n"
        "val clean = raw.select(\n"
        "  coalesce(col(\"user_id\").cast(\"string\"), lit(\"\")).as(\"user_id\"),\n"
        "  coalesce(col(\"parent_asin\").cast(\"string\"), lit(\"\")).as(\"parent_asin\"),\n"
        "  coalesce(col(\"timestamp\").cast(\"string\"), lit(\"\")).as(\"timestamp\"),\n"
        "  trim(coalesce(col(\"title\").cast(\"string\"), lit(\"\"))).as(\"title\"),\n"
        "  trim(regexp_replace(coalesce(col(\"text\").cast(\"string\"), lit(\"\")), \"\\\\s+\", \" \")).as(\"text\"),\n"
        "  col(\"rating\"), col(\"asin\"), col(\"review_date\"),\n"
        "  col(\"helpful_vote\"), col(\"verified_purchase\"))\n"
        "// 2) 去重：按业务键与全文判重，保留首条（500,000 条去重后为 494,476 条）\n"
        "  .dropDuplicates(Seq(\"user_id\", \"parent_asin\", \"timestamp\", \"title\", \"text\"))\n"
        "// 3) 统一 review_id = sha256(user_id||parent_asin||timestamp||title||text)\n"
        "  .withColumn(\"_base\", sha2(concat_ws(\"||\",\n"
        "    col(\"user_id\"), col(\"parent_asin\"), col(\"timestamp\"), col(\"title\"), col(\"text\")), 256))\n"
        "  .withColumn(\"_idx\", monotonically_increasing_id())\n"
        "  .withColumn(\"_seq\", row_number().over(Window.partitionBy(\"_base\").orderBy(\"_idx\")))\n"
        "  .withColumn(\"review_id\", when(col(\"_seq\") === 1, col(\"_base\"))\n"
        "    .otherwise(concat(col(\"_base\"), lit(\"_\"), col(\"_seq\"))))\n"
        "  .drop(\"_base\", \"_idx\", \"_seq\")\n"
        "  .select((col(\"review_id\") +: clean.columns.filter(_ != \"review_id\").map(col)): _*)\n"
        "clean.coalesce(1).write.mode(\"overwrite\").option(\"compression\", \"snappy\")\n"
        "  .parquet(\"data/collect/processed/reviews_clean.parquet\")",
    )

    r.h3("2.2.3　数据变换与特征构造")
    r.p("在清洗后的明细表之上构造了 7 组派生特征，每一组都对应下游某一分析任务。各表字段含义逐一说明如下。")
    r.p(
        "（1）文本形态特征表（review_text_features，494,476 行）：review_id 为评论全局唯一标识；"
        "parent_asin 为所属商品的父编号；user_id 为评论者编号；timestamp 为评论毫秒时间戳；"
        "text_length 为评论正文字符数；title_length 为评论标题字符数；"
        "exclamation_count 为正文中感叹号个数；question_count 为正文中问号个数；"
        "uppercase_ratio 为正文大写字母数占字母总数的比例，用于识别全大写等异常文本；"
        "text_sha1 为规范化正文的 SHA1 哈希值，用于精确重复识别。该表用于异常评论检测与近重复识别。"
    )
    r.p(
        "（2）用户聚合特征表（user_features，475,101 行）：user_id 为用户编号；review_count 为该用户评论总条数；"
        "avg_rating 为平均评分；rating_variance 为评分方差，反映评分波动程度；"
        "low_rating_count 为 1 至 2 星评论条数；high_rating_count 为 4 至 5 星评论条数；"
        "first_timestamp 与 last_timestamp 分别为最早与最晚评论的毫秒时间戳。"
        "在此基础上，用户异常行为分析进一步派生 product_count（涉及的不同商品数）、"
        "short_interval_ratio（相邻评论间隔小于 1 小时的比例）与 max_24h_ratio（24 小时内最大评论数占比），"
        "作为频率、突发性、评分模式与活跃度四维评分的输入。"
    )
    r.p(
        "（3）商品聚合特征表（product_features，21,164 行）：parent_asin 为商品父编号；"
        "review_count 为商品评论总数；avg_rating 为平均评分；rating_variance 为评分方差；"
        "low_rating_count 为 1 至 2 星评论条数，low_rating_ratio 为其占评论总数的比例；"
        "high_rating_count 为 4 至 5 星评论条数，high_rating_ratio 为其占比；"
        "verified_count 为验证购买评论条数，verified_purchase_ratio 为其占比；"
        "first_timestamp 与 last_timestamp 分别为该商品最早与最晚评论的毫秒时间戳。"
        "这些字段用于商品分层、KMeans 聚类与六维风险评分的背景指标。"
    )
    r.p(
        "（4）商品日级特征表（daily_product_features，394,455 行）：按 parent_asin 与 review_date 分组聚合，"
        "其中 parent_asin 为商品父编号，review_date 为评论日期，review_count 为当日评论数，"
        "avg_rating 为当日平均评分，low_rating_count 为当日 1 至 2 星评论数，"
        "low_rating_ratio 为当日低评分率，high_rating_count 为当日 4 至 5 星评论数，"
        "high_rating_ratio 为当日高评分率。该表按自然月汇总后作为趋势预测月度序列的输入，"
        "并用于计算评论突增特征 burst_score（近 30 日日均评论数归一化后的分位突增程度）。"
    )
    r.p(
        "（5）用户—商品边表（user_product_edges，494,476 行）：user_id 为用户编号，parent_asin 为商品父编号，"
        "review_count 为该用户对同一商品的评论条数，作为图边权重；同表另保留 asin、timestamp、rating、"
        "verified_purchase 与 helpful_vote 便于溯源。按（user_id，parent_asin）归并后得到 494,031 条唯一边"
        "（其中 493,611 条权重为 1，403 条为 2，13 条为 3，2 条为 4，1 条为 5），用于 GraphX 构图与社区发现。"
    )
    r.p(
        "（6）商品图片表（product_images，106,054 行）：parent_asin 为商品父编号；"
        "image_index 为图片在商品图片列表中的顺序号；variant 为图片规格类型；"
        "thumb、large、hi_res 分别为缩略图、大图与高清图地址；image_url 为首选图片地址；"
        "is_primary 标记该图片是否为主图。该表覆盖 21,145 个商品的主图，供 RAG 商品卡与前端展示。"
    )
    r.p(
        "（7）建模派生特征：情感分类以 title 与 text 拼接并小写化后的文本为输入，"
        "依次经过分词（Tokenizer）、停用词过滤（StopWordsRemover）、词袋计数（CountVectorizer，词表 16,384，minDF=3）"
        "与逆文档频率加权（IDF）得到 TF-IDF 向量，并拼接 7 维词典与结构特征："
        "标题极性分、开头极性分、结论极性分、正文极性分、Pros 计数、Cons 计数与词典命中总数。"
        "趋势预测构造 10 个滞后特征：lag_1、lag_2、lag_3、lag_6、lag_12 分别为前 1、2、3、6、12 个月的评论量；"
        "rolling_mean_3、rolling_mean_6、rolling_mean_12 分别为前 3、6、12 个月的滑动平均评论量；"
        "lag_growth_3、lag_growth_6 为相对前期均值的增长率。全部特征只使用预测月之前的数据，防止目标泄漏。"
    )

    r.h3("2.2.4　预处理结果")
    r.p("预处理前后的关键指标对比如表 2-4 所示：评论记录由 500,000 条降为 494,476 条，字段数由 10 个增加为 11 个，并额外派生出 5 类特征表。")
    r.table(
        "表2-4　预处理前后数据对比",
        ["指标", "预处理前", "预处理后", "说明"],
        [
            ["评论记录数", "500,000", "494,476", "规范化去重剔除 5,524 条（1.10%）"],
            ["评论字段数", "10", "11", "新增全局 review_id"],
            ["独立用户数", "475,101", "475,101", "去重未影响用户规模"],
            ["商品数", "21,164", "21,164", "与商品元数据表一致"],
            ["派生特征表", "0", "7 类", "文本特征 494,476；用户特征 475,101；商品特征 21,164；日级特征 394,455；边表 494,476；图片表 106,054"],
            ["文本缺失", "约 0.10%", "490 条（置空串）", "检索前按 length(text)>0 过滤"],
        ],
        font_size=8.5,
        col_align=["l", "c", "c", "l"],
    )
    r.p("预处理后的特征样例（前 5 条，按 review_id 排序前）如表 2-5 所示，字段均为派生后的特征字段。")
    r.table(
        "表2-5　预处理后数据样例（前 5 条）",
        ["review_id（前16位）", "rating", "text_length", "title_length", "review_date", "helpful_vote", "verified_purchase"],
        [
            ["aeb080028b0477af", "2.0", "40", "18", "2015-05-23", "0", "true"],
            ["0ba0be955849084c", "5.0", "91", "12", "2023-02-02", "1", "true"],
            ["2ee2b94b9e5b98f3", "5.0", "32", "23", "2022-04-13", "0", "true"],
            ["6fa69215b51868aa", "5.0", "285", "30", "2018-12-09", "0", "true"],
            ["5fadbf0d49e24f56", "5.0", "116", "22", "2020-07-06", "0", "true"],
        ],
        font_size=8,
        col_align=["l", "c", "c", "c", "c", "c", "c"],
    )

    # ------------------------------------------------------------------ 2.3
    r.h2("2.3　数据上传与数据存储")
    r.h3("2.3.1　存储方案设计")
    r.p(
        "平台采用“分层存储、同一份数据多引擎共享”的方案：① 原始层（raw）：采集得到的 JSONL 原样保留，便于审计与重放；"
        "② 明细层（processed）：清洗后的评论、商品、用户、日级特征以 Parquet（Snappy 压缩）保存于 data/collect/processed/（约 601 MB），"
        "其中 reviews_clean.parquet 494,476 行、review_text_features 同规模、product_metadata 21,164 行、product_images 106,054 行；"
        "③ 分析结果层（analysis）：全部 Spark 作业通过统一的 JobUtils.saveAsHive 写入 data/analysis/<表名>/ 下的 Parquet 文件"
        "（约 197 MB），同时注册 Spark 临时视图；在 Hive 模式下自动建立 amazon_reviews 库下的外部表；④ 检索层（rag_index）："
        "Lucene 索引（products / reviews / analysis 三个目录，约 533 MB）与模型文件（models/，约 182 MB）；"
        "⑤ 模型输出层（model_output，约 2 MB）：Flink 告警 JSONL 等中间产物；"
        "⑥ 调度与元数据：JobsController 的作业状态、各结果表的 batch_id 与 Hive Metastore（MySQL）。"
    )
    r.p(
        "选择 Parquet + Hive 的理由：列式存储对“按 rating、timestamp、parent_asin 聚合”的 SQL 只扫描相关列，压缩后体积约为原始 JSONL 的 1/5；"
        "Hive 外部表不复制数据，删除表不影响文件，特别适合课程实验反复重跑；Spark 既可通过 Hive 表也可通过 LocalCatalog 的临时视图"
        "直接读取同一路径，Windows 本机（AMAZON_USE_HIVE=false）与 Docker 环境可以无缝切换。"
    )
    r.table(
        "表2-6　数据存储目录与容量",
        ["目录", "内容", "规模（实测）", "说明"],
        [
            ["data/collect/processed", "清洗后评论、商品、用户/商品/日级特征、边表、图片表", "601 MB", "7 张主表；reviews_clean 494,476 行、edges 494,476 行、images 106,054 行"],
            ["data/analysis", "32 张 Spark 分析结果表（统计/异常/重复/用户/图/风险/趋势/情感/聚类/告警）", "197 MB", "统一 batch_id 字段，可按批次覆盖重写"],
            ["data/rag_index", "products / reviews / analysis 三个 Lucene 索引", "533 MB（products 167 MB、reviews 约 365 MB、analysis 约 1 MB）", "BM25 + HNSW；带 DONE 标记与 metrics.json"],
            ["models", "bge-small-en-v1.5（133 MB fp32 + 32 MB int8）、ms-marco-MiniLM-L-6-v2", "182 MB", "ONNX Runtime 推理；加入 .gitignore，不随代码提交"],
            ["data/model_output", "Flink 告警 JSONL 等中间产物", "约 2 MB", "中间产物，可由脚本重新生成"],
        ],
        font_size=8,
        col_align=["l", "l", "l", "l"],
    )

    r.h3("2.3.2　数据上传与建表")
    r.p(
        "数据上传与建表分为 HDFS/Hive 路径与本地/Docker 路径两种模式：前者执行 hdfs dfs -put 上传 Parquet 后，用 Hive DDL 建立外部表；"
        "后者由 LocalCatalog 在 Spark 启动时扫描 data/collect/processed 并按表名注册 createOrReplaceTempView。"
        "分析结果表统一落在 data/analysis/ 目录，供 LocalCatalog 在服务重启后自动恢复为临时视图。关键命令如代码 2-3 所示。"
    )
    r.code(
        "代码2-3　数据上传与 Hive 建表命令",
        "# 1) 上传清洗后的 Parquet 到 HDFS（HDFS/Hive 模式）\n"
        "hdfs dfs -mkdir -p /data/amazon_reviews/clean\n"
        "hdfs dfs -put -f data/collect/processed/*.parquet /data/amazon_reviews/clean/\n"
        "# 2) 建立 Hive 外部表（与 Spark SQL 共享元数据）\n"
        "CREATE EXTERNAL TABLE amazon_reviews.reviews (\n"
        "  review_id string, rating double, title string, text string, asin string,\n"
        "  parent_asin string, user_id string, timestamp bigint, review_date string,\n"
        "  helpful_vote bigint, verified_purchase boolean\n"
        ") STORED AS PARQUET LOCATION '/data/amazon_reviews/clean';\n"
        "# 3) 本地/Docker 单机模式：Spark 直接注册临时视图（LocalCatalog）\n"
        "spark.read.parquet(path).createOrReplaceTempView(\"reviews\")",
    )
    r.figure("2-2", "Hive 建表与数据上传执行截图", "能看出命令执行成功与结果（如 hive 建表成功提示、hdfs 文件列表或 spark.read 行数/分区信息）。")

    r.h3("2.3.3　库表结构")
    r.p("核心明细表 amazon_reviews.reviews 的字段结构如表 2-7 所示；其余 30 余张分析结果表均采用“业务字段 + batch_id”的统一结构，例如 review_anomaly_results、duplicate_review_pairs、user_anomaly_results、product_risk_results、product_trend_predictions、sentiment_model_metrics、kmeans_model_metrics、flink_alerts 等，batch_id 用于保证同一次实验的结果可追溯、避免多批次数据混用。")
    r.table(
        "表2-7　Hive 明细表 amazon_reviews.reviews 结构",
        ["字段名", "类型", "注释"],
        [
            ["review_id", "string", "评论全局唯一 ID（sha256(user_id‖parent_asin‖timestamp‖title‖text)）"],
            ["rating", "double", "星级评分（1～5）"],
            ["title", "string", "评论标题（规范化后）"],
            ["text", "string", "评论正文（规范化后，缺失置空串）"],
            ["asin", "string", "变体 ASIN"],
            ["parent_asin", "string", "商品父 ASIN（分区/关联键）"],
            ["user_id", "string", "用户匿名 ID"],
            ["timestamp", "bigint", "评论时间戳（Unix 毫秒）"],
            ["review_date", "string", "评论日期（yyyy-MM-dd）"],
            ["helpful_vote", "bigint", "有用票数"],
            ["verified_purchase", "boolean", "是否验证购买"],
        ],
        font_size=8.5,
        col_align=["l", "c", "l"],
    )

    # ------------------------------------------------------------------ 2.4
    r.h2("2.4　数据一致性与唯一标识设计")
    r.h3("2.4.1　review_id 统一规则")
    r.p(
        "项目将 review_id 定义为全局统一的主键规则（util/ReviewId.scala），"
        "各模块统一读取该持久化列，保证同一条评论在统计、异常、重复、图计算与 RAG 之间可互相回查。"
        "规则实现如代码 2-4 所示。"
    )
    r.formula(r"\mathrm{review\_id} = \mathrm{SHA256}\left(\mathrm{user\_id} \parallel \mathrm{parent\_asin} \parallel \mathrm{timestamp} \parallel \mathrm{title} \parallel \mathrm{text}\right)")
    r.p("其中 $\parallel$ 表示字符串拼接，空字段以空串替代；四项内容完全相同的重复记录按数据顺序在哈希值后追加 $\_2$、$\_3$ 消歧，保证 494,476 条记录主键全部唯一。")
    r.code(
        "代码2-4　全局统一 review_id 规则（ReviewId.scala 节选）",
        "object ReviewId {\n"
        "  private val Sha256 = MessageDigest.getInstance(\"SHA-256\")\n"
        "  // base = sha256(user_id||parent_asin||timestamp||title||text)\n"
        "  def base(userId: String, parentAsin: String, timestamp: Long,\n"
        "           title: String, text: String): String = {\n"
        "    val raw = s\"${nz(userId)}||${nz(parentAsin)}||$timestamp||${nz(title)}||${nz(text)}\"\n"
        "    Sha256.digest(raw.getBytes(StandardCharsets.UTF_8))\n"
        "      .map(b => f\"$b%02x\").mkString\n"
        "  }\n"
        "  // 冲突消歧：同一 base 的第 n 条追加 _n（n>=2）\n"
        "  def disambiguate(base: String, occurrence: Int): String =\n"
        "    if (occurrence <= 1) base else s\"${base}_$occurrence\"\n"
        "  def nz(s: String): String = if (s == null) \"\" else s\n"
        "}",
    )
    r.p(
        "该规则在三处落地：① 采集阶段（CollectService）按同一公式生成并写入 review_id 列；"
        "② 历史数据由 Spark 作业 ReviewIdBackfillJob 按行序重算并写回 reviews_clean.parquet 与 "
        "review_text_features.parquet，同时产出 review_id_backfill_report.json（行数、唯一内容组数、重复内容组数与消歧条数）；"
        "③ 所有 Spark 作业统一经 JobUtils.ensureReviewId() 读取该列，缺失时才按同一公式派生，保证跨模块标识一致。"
    )

    r.h3("2.4.2　跨模块数据关联机制")
    r.p(
        "统一 review_id 后，系统内部形成了一条可回查的关联链：RAG 评论文档的 id 为 rev:<review_id>，"
        "异常检测结果 review_anomaly_results、近重复结果 duplicate_review_pairs、用户异常结果 user_anomaly_results 均保留 review_id / user_id / parent_asin 字段；"
        "商品风险结果 product_risk_results 以 parent_asin 为主键，可由评论的 parent_asin 关联。"
        "例如，在 RAG 返回的证据表中点击任一证据编号，即可用该 review_id 在“评论异常检测”“近重复评论”页面查到对应记录；"
        "实测对问题“B00176T9OY 这款商品有哪些主要问题？”返回的 8 条评论证据中，有 4 条直接在 review_anomaly_results 中命中"
        "（其余为正常评论或非异常文本），验证了 RAG 检索、异常检测与风险评估之间的跨模块关联链路。"
    )
    r.p(
        "在表间关联键上，系统形成以下约定：评论级统一用 review_id；用户级统一用 user_id；商品级统一用 parent_asin；"
        "图分析节点名保留 user_id / parent_asin 并可映射回原表；时间统一使用 Unix 毫秒 timestamp 与 yyyy-MM-dd 的 review_date。"
        "风险评分作业在计算前还会校验上游异常、重复、用户三类结果的 batch_id 时间差是否小于 24 小时，"
        "若不一致则拒绝混批次计算，从机制上避免“新异常 + 旧重复”拼出的错误风险分。"
    )

    r.h3("2.4.3　数据口径核对")
    r.p(
        "项目中存在多组容易混淆的统计口径，为便于报告阅读与结果复核，统一列在表 2-8 中。需要特别注意：500,000 为原始采集行数，"
        "494,476 为文本规范化去重后的行数，494,031 为用户—商品唯一边数（同一用户对同一商品多次评论合并），三者含义不同。"
    )
    r.table(
        "表2-8　关键统计口径对照",
        ["指标", "数值", "口径/来源", "说明"],
        [
            ["原始评论行数", "500,000", "采集选品累计", "按 parent_asin 评论数 ≤5000 稳定累加"],
            ["清洗后评论数", "494,476", "reviews_clean.parquet 行数", "规范化后按 5 元组判重保留首条，剔除 5,524 条"],
            ["唯一 review_id 数", "494,476", "review_id 列去重计数", "与行数一致，全部唯一"],
            ["用户—商品唯一边数", "494,031", "edges 表 (user_id, parent_asin) 去重", "494,476 行评论合并同用户同商品重复评论 445 条"],
            ["独立用户数", "475,101", "reviews 表 user_id 去重", "user_features / user_statistics 均为 475,101 行"],
            ["独立商品数", "21,164", "reviews 表 parent_asin 去重", "与 product_metadata 行数一致"],
            ["商品图片记录数", "106,054", "product_images 行数", "覆盖 21,145 个商品的主图与多角度图"],
            ["涉及近重复的评论数", "69,376", "duplicate_review_pairs 两端 review_id 去重", "73,989 对中部分评论出现在多对中"],
        ],
        font_size=8,
        col_align=["l", "c", "l", "l"],
    )

    r.h3("2.4.4　数据完整性校验")
    r.p(
        "项目编写了自动化数据完整性测试脚本 scripts/test_data_integrity.py，对行数、主键、哈希规则、缺失率、表间对齐、边数、"
        "商品图片覆盖与 URL 有效性等 13 项进行断言，并输出 experiments/data_integrity_report.json。最近一次运行 13 项全部通过，"
        "结果如表 2-9 所示（其中 200 条抽样复核 review_id 哈希规则，0 条不一致）。"
    )
    r.table(
        "表2-9　数据完整性测试结果（13/13 通过）",
        ["序号", "检查项", "结果", "实测细节"],
        [
            ["1", "reviews 行数 = 494,476（清洗去重后）", "通过", "rows=494,476"],
            ["2", "review_id 非空", "通过", "全部 494,476 条非空"],
            ["3", "review_id 全局唯一", "通过", "unique=494,476 / 494,476"],
            ["4", "review_id = sha256(规则)（抽样 200 条）", "通过", "mismatch=0"],
            ["5", "text 缺失率 < 1%", "通过", "null=490（0.10%）"],
            ["6", "rating 缺失率 < 1%", "通过", "null=0"],
            ["7", "review_text_features 与 reviews 逐行对齐", "通过", "user_id / parent_asin 全等"],
            ["8", "features.review_id 与 reviews 同序一致", "通过", "494,476 个 ID 顺序完全一致"],
            ["9", "user_product_edges 行数 = 494,476", "通过", "rows=494,476"],
            ["10", "去重 (user, parent_asin) 边数 = 494,031", "通过", "unique=494,031"],
            ["11", "products 行数 = 21,164", "通过", "rows=21,164"],
            ["12", "商品主图覆盖 ≥ 21,000 个商品", "通过", "primary_asins=21,145"],
            ["13", "图片 image_url 无空值", "通过", "empty=0"],
        ],
        font_size=8.5,
        col_align=["c", "l", "c", "l"],
    )
    r.p(
        "除完整性检查外，数据质量监控还包括：每日作业运行日志写入 logs/ 目录；每个结果表保留 batch_id；"
        "RAG 索引目录写入 DONE 标记与 metrics.json；前后端接口统一返回 {code, message, data}，前端对空结果展示明确的空态提示。"
        "这些机制共同保证了“换一台机器、按文档重新启动”时结果可复现、问题可定位。"
    )

    # ------------------------------------------------------------------ 2.5
    r.h2("2.5　实时流处理与窗口预警")
    r.h3("2.5.1　链路设计")
    r.p(
        "为覆盖流式处理能力，项目实现了涵盖真实外部实时流与历史回放、Kafka 消息传输、Flink 事件时间窗口、告警落盘入库以及 Web 展示的链路。"
        "生产者侧有两类入口（共用同一 Kafka topic amazon-reviews-replay，3 分区，消息结构一致）："
        "① LiveStreamProducer 直连 Wikimedia EventStreams 官方 SSE 实时编辑流（约 20~30 条/秒，无需密钥），"
        "将过滤后的真实新事件映射为同结构消息写入 Kafka（作者映射为 user_id，域名映射为 parent_asin，编辑说明映射为 text，"
        "简易英文情感词典映射为 rating，到达时刻映射为 event_timestamp），可通过环境变量 LIVE_SOURCE=hn 切换为 Hacker News 低速备选源；"
        "② ReplayProducer 从 reviews 表按 timestamp 排序读取前 50,000 条历史评论，按 1,000 条/秒限速回放并生成连续 event_timestamp。"
        "FlinkAlertJob 以 KafkaSource 消费（latest 起读，避免重启重放积压；历史回放由 job=replay 显式触发，消费组 flink-alert-g0，并行度 1），"
        "把 event_timestamp 作为事件时间并设置 1 秒乱序容忍水位线、3 秒空闲检测，按 parent_asin 分组进入 5 秒滚动事件时间窗口，"
        "叠加 1 秒处理时间定时触发，保证高吞吐与低流量下都能低延迟产出告警；窗口内聚合评论量、平均评分、低评分率、异常文本数与单用户最大评论数，"
        "触发四类预警规则；告警经状态去重后写入 JSONL，并可由 AlertIngestJob 落入 flink_alerts 表供 Web 端读取。链路组件与配置如表 2-10 所示。"
    )
    r.table(
        "表2-10　实时预警链路组件与配置",
        ["组件", "配置/实现", "说明"],
        [
            ["ReplayProducer", "读取 reviews 前 50,000 条（ORDER BY timestamp），1,000 条/秒写入", "历史回放；生成连续 event_timestamp（约 +5 ms）压缩时间轴"],
            ["LiveStreamProducer", "直连 Wikimedia EventStreams SSE（https://stream.wikimedia.org/v2/stream/recentchange），需带 User-Agent", "真实外部实时流，约 20~30 条/秒；过滤机器人与空评论后约 6~7 条/秒写入 Kafka"],
            ["StreamIngestController", "POST /api/stream/live/start|stop、GET /live/status|/status", "启停实时流并暴露拉取/推送计数与实时速率"],
            ["Kafka", "本机 3.7.0（Zookeeper 单节点）/ Docker 备选 3.9.1 KRaft，topic amazon-reviews-replay，3 分区", "消息字段：user_id、parent_asin、rating、text、title、timestamp、event_timestamp、source"],
            ["FlinkAlertJob", "Flink 1.20.0；KafkaSource latest（历史回放单独触发）；水位线 1 s + 空闲 3 s；5 s 滚动事件时间窗口 + 1 s 处理时间定时触发；keyBy(parent_asin)", "窗口内计算评论量、平均分、低评分率、异常文本数、单用户最大评论数"],
            ["状态与容错", "Checkpoint 10 s（EXACTLY_ONCE），最小间隔 5 s，超时 60 s；取消时保留状态", "ValueState 保存已发送 alert_id 实现去重"],
            ["输出", "flink_alerts.jsonl + flink_alert_stats.json；AlertIngestJob 写入 flink_alerts 表", "JSONL 告警字段：alert_id、parent_asin、window_start/end、review_count、avg_rating、low_rating_ratio、anomaly_count、alert_type、alert_level、alert_description"],
        ],
        font_size=8,
        col_align=["l", "l", "l"],
    )

    r.h3("2.5.2　窗口聚合与预警规则")
    r.p(
        "FlinkAlertJob 在窗口内对每个商品聚合：评论条数 review_count、平均评分 avg_rating、低评分率 low_rating_ratio、"
        "异常文本数量 anomaly_count（文本为空/全大写/感叹号过多等简单规则计数）、单用户最大评论数 topUser。"
        "四类规则的三级阈值与等级如表 2-11 所示；窗口延迟按 max(0, min(60000, now−window_end)) 截断为非负，吞吐与延迟均取最近 10 秒滚动值，避免历史积压拉偏实时指标。每条告警带唯一标识 alert_id = parent_asin:window_start:alert_type，"
        "经 ValueState 去重后输出，重复回放或窗口定时重复触发都不会产生重复告警。核心代码如代码 2-5 所示。"
        "需要说明：这些规则（如评论量突增、低评分率高、感叹号多）属于“异常预警线索”，不代表已经证实刷单或虚假评论。"
    )
    r.table(
        "表2-11　Flink 窗口预警规则",
        ["规则类型", "触发条件", "等级划分", "说明"],
        [
            ["burst（评论量突增）", "窗口内 review_count ≥ 8", "≥40 为 high，≥15 为 medium，否则 low", "短时间评论量异常集中"],
            ["low_rating_ratio（低评分率过高）", "low_rating_ratio ≥ 0.25 且 review_count ≥ 5", "≥0.70 为 high，≥0.40 为 medium，否则 low", "窗口内差评占比过高"],
            ["anomaly_cluster（异常文本聚集）", "anomaly_count ≥ 1", "≥8 为 high，≥3 为 medium，否则 low", "异常文本（空/全大写/感叹号多）集中出现"],
            ["user_burst（单用户刷屏）", "同一用户在窗口内评论数 ≥ 3", "≥10 为 high，≥5 为 medium，否则 low", "同一用户短时大量评论"],
        ],
        font_size=8.5,
        col_align=["l", "l", "l", "l"],
    )
    r.code(
        "代码2-5　Flink 事件时间窗口与预警规则（FlinkAlertJob 节选）",
        "// 水位线：允许 1 秒乱序 + 3 秒空闲；按 parent_asin 分组进入 5 秒滚动窗口\n"
        "val wm = WatermarkStrategy.forBoundedOutOfOrderness[ReviewEvent](Duration.ofSeconds(5))\n"
        "  .withIdleness(Duration.ofSeconds(10))\n"
        "val alerts = source.assignTimestampsAndWatermarks(wm)\n"
        "  .keyBy(_.parentAsin)\n"
        "  .window(TumblingEventTimeWindows.of(Time.seconds(10)))\n"
        "  .trigger(ContinuousProcessingTimeTrigger.of(Time.seconds(3)))\n"
        "  .process(new AlertProcessFunction())\n"
        "// 窗口内规则（部分）\n"
        "if (reviewCount >= 8) alert(\"burst\", if (reviewCount >= 40) \"high\" else if (reviewCount >= 15) \"medium\" else \"low\",\n"
        "  s\"window reviews=$reviewCount users=${userCnt.size}\")\n"
        "if (lowRatio >= 0.25 && reviewCount >= 5) alert(\"low_rating_ratio\",\n"
        "  if (lowRatio >= 0.7) \"high\" else if (lowRatio >= 0.4) \"medium\" else \"low\", f\"low_rating_ratio=$lowRatio%.2f\")\n"
        "if (anom >= 1) alert(\"anomaly_cluster\", if (anom >= 8) \"high\" else if (anom >= 3) \"medium\" else \"low\",\n"
        "  s\"anomaly_count=$anom\")\n"
        "if (topUser >= 3) alert(\"user_burst\", if (topUser >= 10) \"high\" else if (topUser >= 5) \"medium\" else \"low\",\n"
        "  s\"user_max_reviews_in_window=$topUser\")\n"
        "// 去重：alert_id = parent_asin:window_start:alert_type，ValueState 记录已发送\n"
        "if (!seen.contains(alertId)) { seen.update(alertId, true); out.collect(alert) }",
    )

    r.h3("2.5.3　告警产出与结果分析")
    r.p(
        "AlertIngestJob 将 flink_alerts.jsonl 去重后写入 flink_alerts 表，共 4,981 条告警（alert_id 全部唯一），覆盖 535 个商品，"
        "窗口时间范围为 2025-01-01 04:59 至 20:48（由回放生成的 event_timestamp 决定，并非真实业务日期）。按类型统计（表 2-12）："
        "low_rating_ratio 2,793 条（56.1%）、burst 2,114 条（42.4%）、user_burst 74 条（1.5%）、anomaly_cluster 0 条；"
        "按等级统计：medium 4,504 条（90.4%）、high 477 条（9.6%）。告警平均窗口评论数 15.12 条；low_rating_ratio 告警平均 7.96 条评论，"
        "burst 告警平均 24.85 条评论。该结果说明：在当前回放数据中，低评分率与评论量突增是两类主要预警信号；"
        "异常文本聚集规则在本批数据中未触发（阈值 ≥3 相对于 10 秒窗口较严格）。"
    )
    r.table(
        "表2-12　Flink 告警产出统计（flink_alerts，4,981 条）",
        ["告警类型", "条数", "占比", "其中 high", "其中 medium", "涉及商品数", "平均窗口评论数"],
        [
            ["low_rating_ratio", "2,793", "56.1%", "297", "2,496", "465", "7.96"],
            ["burst", "2,114", "42.4%", "180", "1,934", "153", "24.85"],
            ["user_burst", "74", "1.5%", "0", "74", "70", "7.59"],
            ["anomaly_cluster", "0", "0%", "0", "0", "0", "—"],
            ["合计", "4,981", "100%", "477", "4,504", "535（去重）", "15.12"],
        ],
        font_size=8,
        col_align=["l", "c", "c", "c", "c", "c", "c"],
    )
    r.figure("2-3", "Flink 实时预警作业运行日志截图", "Flink 作业输出（ALERT> WindowAlert(...)，含窗口起止、评论数、低评分率、告警类型与等级）或实时预警页面告警列表；若两页都截，可并排为一张图。")

    r.h3("2.5.4　实时接入验证与口径边界")
    r.p(
        "为验证“与历史快照不同的真实新数据”能低延迟完成处理与可视化，启动 LiveStreamProducer 直连 Wikimedia EventStreams SSE："
        "实时流稳定约 7.5～8.0 条/秒，Flink 实测滚动吞吐约 7.5～8.7 事件/秒，平均窗口延迟约 3～4 ms（非负），"
        "与实时流速率基本一致。窗口规则扩展为三级四类后，累计落盘 flink_alerts.jsonl 已保存约 1.99 万条告警"
        "（低/中/高三级均存在，例如某一时刻统计为低 12,584 / 中 6,480 / 高 792），"
        "其中既有历史回放基线 4,981 条，也有实时流持续新增的告警。"
        "为避免只看最近 30 条导致图表剧烈波动，系统新增 /api/data/alerts/stats 读取全量 JSONL 输出累计类型分布、"
        "累计等级分布、近 20 分钟每分钟新增与累计曲线、高频告警对象 Top 8；/alert 页面每 2 秒刷新上述累计图与实时吞吐趋势。"
        "实时接入与统计接口如表 2-13 所示。"
    )
    r.table(
        "表2-13　实时数据接入接口",
        ["接口", "方法", "用途", "数据去向"],
        [
            ["/api/stream/live/start、/api/stream/live/stop", "POST", "启停真实外部实时流（默认 Wikimedia SSE，LIVE_SOURCE=hn 可切 HN）", "Kafka amazon-reviews-replay"],
            ["/api/stream/live/status、/api/stream/status", "GET", "实时流运行状态、已处理/已推送计数、实时速率与 Kafka 配置", "LiveStreamStatus 运行期指标"],
            ["/api/data/flink/stats", "GET", "Flink 最近 10 秒滚动吞吐、平均窗口延迟（非负）与累计窗口/告警数", "flink_alert_stats.json"],
            ["/api/data/alerts/stats", "GET", "全量告警累计统计：类型/等级分布、近 20 分钟趋势、高频对象 Top 8", "flink_alerts.jsonl"],
        ],
        font_size=8,
        col_align=["l", "c", "l", "l"],
    )
    r.p(
        "口径边界：Amazon 官方 Product Advertising API 5.0 不提供评论正文，直接爬取评论页违反服务条款且不稳定，"
        "因此本系统不宣称直连 Amazon 实时评论；本模块使用 Wikimedia EventStreams 官方公开实时流作为真实外部数据源，"
        "按域名聚合编辑事件以复现窗口预警规则，并用简易英文情感词典把文本映射到 1～5 星评分"
        "（仅作规则演示，不等同于 Amazon 真实评分或刷评标签）。其 Kafka、Flink 与可视化链路与历史回放完全一致。"
    )
