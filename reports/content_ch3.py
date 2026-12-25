# -*- coding: utf-8 -*-
"""第3章 评论统计分析、异常评论检测与近重复识别"""


def write(r):
    r.h1("3　评论统计分析、异常评论检测与近重复识别")
    r.p(
        "本章围绕“评论数据本身长什么样、哪些评论或用户可疑、可疑到什么程度”展开：先给出评分、文本、时间、商品与用户五个维度的"
        "统计分析；再介绍无监督异常评论检测（Z-Score + Isolation Forest）；然后介绍基于 SHA1/SimHash/MinHash 的近重复评论识别；"
        "最后介绍用户异常行为的多维评分。四类分析结果分别写入 data/analysis 下的 review_rating_statistics、review_text_statistics、"
        "review_time_statistics、product_statistics、user_statistics、review_anomaly_results、duplicate_review_pairs、user_anomaly_results 表。"
    )

    # ------------------------------------------------------------------ 3.1
    r.h2("3.1　评论统计分析")
    r.h3("3.1.1　统计任务设计与实现")
    r.p(
        "分析目的：完整刻画评论数据的基本盘（评分结构、时间活跃度、文本形态与用户/商品长尾），为异常检测、风险评估和趋势预测提供基线，"
        "并回答“平台评论是以好评为主还是差评风险被低估”的问题。分析思路：以 reviews 表为数据源，按评分档位（low≤2 星、mid=3 星、"
        "high≥4 星）统计评论量与占比，按月/年统计评论量、平均分与低评分率，按文本统计长度/标点/大写比例，输出 Top 商品与用户长尾分布。"
        "核心 SQL 如代码 3-1 所示（节选自 ReviewStatsJob）。"
    )
    r.code(
        "代码3-1　评论量与评分分布统计（Spark SQL，节选）",
        "val ratingStats = spark.sql(\"\"\"\n"
        "  SELECT CASE WHEN rating <= 2 THEN 'low' WHEN rating < 4 THEN 'mid' ELSE 'high' END AS rating_bucket,\n"
        "         COUNT(*) AS review_count,\n"
        "         ROUND(COUNT(*) / SUM(COUNT(*)) OVER (), 4) AS ratio,\n"
        "         ROUND(AVG(rating), 4) AS avg_rating\n"
        "  FROM reviews GROUP BY 1\n"
        "\"\"\")\n"
        "val timeStats = spark.sql(\"\"\"\n"
        "  SELECT substr(review_date, 1, 7) AS period, COUNT(*) AS review_count,\n"
        "         ROUND(AVG(rating), 3) AS avg_rating,\n"
        "         ROUND(SUM(CASE WHEN rating <= 2 THEN 1 ELSE 0 END) / COUNT(*), 4) AS low_rating_ratio\n"
        "  FROM reviews WHERE review_date IS NOT NULL GROUP BY 1 ORDER BY 1\n"
        "\"\"\")",
    )
    r.figure("3-1", "Spark 统计作业运行日志截图", "Spark 作业运行输出（如 exp1 作业完成信息、生成 5 张统计表、批号 batch_id 等），白色或浅色背景、字迹清晰。")

    r.h3("3.1.2　评分分布与文本形态")
    r.p(
        "运行结果：5 类统计表均成功产出（review_rating_statistics 21,168 行、review_time_statistics 310 行、review_text_statistics 6 行、"
        "product_statistics 20,894 行、user_statistics 475,101 行）。评分分布如表 3-1 所示：高分（4～5 星）评论占 74.95%，"
        "低分（1～2 星）占 18.30%，其中 5 星单项即占 62.12%，与电商评论普遍“好评偏多”的规律一致；验证购买比例 91.77%（453,768 / 494,476），"
        "时间跨度覆盖 1999-12-08 至 2023-09-09。低评分虽然总量仅 18.30%（90,508 条），但绝对量接近 9 万条，是后续异常检测与商品风险分层中"
        "区分度最高的信号之一。"
    )
    r.table(
        "表3-1　评分分布统计（N = 494,476）",
        ["星级", "评论数", "占比", "所属档位"],
        [
            ["1 星", "64,494", "13.04%", "低分（low）"],
            ["2 星", "26,014", "5.26%", "低分（low）"],
            ["3 星", "33,372", "6.75%", "中分（mid）"],
            ["4 星", "63,436", "12.83%", "高分（high）"],
            ["5 星", "307,160", "62.12%", "高分（high）"],
            ["合计", "494,476", "100.00%", "low 18.30% / mid 6.75% / high 74.95%"],
        ],
        font_size=8.5,
        col_align=["c", "c", "c", "c"],
    )
    r.p(
        "文本形态方面，全部评论平均长度 238.87 字符、中位数 122 字符（P25=48、P75=268、最大 31,461 字符），平均标题长度 23.5 字符，"
        "平均感叹号数 0.356，平均问号数 0.034，大写字母占比均值 0.0532。按评分分档统计（表 3-2）可以发现：5 星好评的文本明显更短"
        "（均值 195.1、中位数 99），而 1～4 星评论的平均长度在 260～340 字符之间，说明“差评/中评往往写得更长、更详细”；"
        "低分长评因此也是异常检测中文本长度特征的高发区。需要注意的是，文本长度长并不等于异常——它更可能代表用户认真描述了问题。"
    )
    r.table(
        "表3-2　不同评分档位的文本长度统计",
        ["评分", "评论数", "平均长度", "中位数（P50）", "P95", "特征观察"],
        [
            ["5 星", "307,160", "195.1", "99", "678", "长度最短，多为简短好评"],
            ["4 星", "63,436", "335.1", "164", "1,196", "长度显著高于 5 星"],
            ["3 星", "33,372", "340.4", "185", "1,143", "中评叙述最详细"],
            ["2 星", "26,014", "339.0", "201", "1,090", "差评中位数最高"],
            ["1 星", "64,494", "260.0", "154", "829", "一星数量最多，长度略低于 2 星"],
            ["整体", "494,476", "238.9", "122", "—", "长尾明显，最大 31,461 字符"],
        ],
        font_size=8,
        col_align=["c", "c", "c", "c", "c", "l"],
    )

    r.h3("3.1.3　时间趋势、Top 商品与用户长尾")
    r.p(
        "按年统计（表 3-3）显示：2018～2021 年评论量持续上升（46,134 → 66,571），2021 年达到峰值，随后 2022 年回落到 52,402 条；"
        "平均评分从 2018 年的 4.07 缓慢下降到 2022 年的 3.93，低评分率从 18.3% 升到 22.2%，2023 年（仅收录至 9 月 9 日）为 21.6%。"
        "这一趋势提示：评论量增长的同时，负面反馈占比也在上升，商品质量风险需要更细颗粒度的监控。"
    )
    r.table(
        "表3-3　年度评论量、平均评分与低评分率（2018～2023）",
        ["年份", "评论数", "平均评分", "低评分率", "说明"],
        [
            ["2018", "46,134", "4.07", "18.3%", "—"],
            ["2019", "54,940", "4.14", "17.2%", "低评分率最低年份"],
            ["2020", "60,342", "4.09", "18.4%", "—"],
            ["2021", "66,571", "4.01", "20.4%", "评论量峰值"],
            ["2022", "52,402", "3.93", "22.2%", "低评分率最高"],
            ["2023", "22,165", "3.96", "21.6%", "仅统计至 2023-09-09，非完整年度"],
        ],
        font_size=8.5,
        col_align=["c", "c", "c", "c", "l"],
    )
    r.p(
        "按商品统计（表 3-4）：评论量最多的 5 个商品中，B08RD8K7ZG 以 4,785 条评论居首，但平均评分仅 3.395、低评分率高达 36.3%，"
        "属于典型的“高销量、高争议”商品；B00E5TQ3OY 则以 4.582 的平均评分和 6.06% 的低评分率呈现高口碑。"
        "按用户统计（表 3-5）：475,101 名用户中仅评论 1 条的有 458,362 人（96.5%），评论 2 条的有 14,817 人（3.1%），"
        "3～5 条 1,868 人，6～10 条 48 人，11 条以上仅 6 人，最多 14 条，人均评论 1.04 条——用户长尾极长，"
        "这意味着“靠单用户评论量识别刷单”的规则只能覆盖极少数用户，必须结合时间突发、评分模式与图中关联行为综合判断。"
    )
    r.table(
        "表3-4　评论量 Top 5 商品（按评论条数）",
        ["排名", "parent_asin", "评论数", "平均评分", "低评分率", "高评分率"],
        [
            ["1", "B08RD8K7ZG", "4,785", "3.395", "36.30%", "54.96%"],
            ["2", "B07458MP46", "4,066", "4.352", "10.06%", "82.37%"],
            ["3", "B0B58ZK8CZ", "3,902", "3.976", "22.63%", "73.12%"],
            ["4", "B00E5TQ3OY", "3,743", "4.582", "6.06%", "91.10%"],
            ["5", "B00176T9OY", "3,575", "4.279", "12.62%", "81.03%"],
        ],
        font_size=8.5,
        col_align=["c", "l", "c", "c", "c", "c"],
    )
    r.table(
        "表3-5　用户评论量分布（475,101 名用户）",
        ["评论条数区间", "用户数", "占比", "说明"],
        [
            ["1 条", "458,362", "96.48%", "绝大多数用户只评价一次"],
            ["2 条", "14,817", "3.12%", "—"],
            ["3～5 条", "1,868", "0.39%", "—"],
            ["6～10 条", "48", "0.01%", "—"],
            ["11 条以上", "6", "0.001%", "最多 14 条"],
            ["合计", "475,101", "100.00%", "人均评论 1.04 条"],
        ],
        font_size=8.5,
        col_align=["c", "c", "c", "l"],
    )

    # ------------------------------------------------------------------ 3.2
    r.h2("3.2　异常评论检测")
    r.h3("3.2.1　问题定义与特征设计")
    r.p(
        "异常评论检测的目标是在没有人工标注“虚假评论”标签的前提下，找出文本形态、评分、互动与用户背景上明显偏离大众的评论线索，"
        "供人工复核与商品风险评分使用。项目采用“规则统计（Z-Score）+ 无监督学习（Isolation Forest）”双路：先用 Z-Score 对文本长度、"
        "标题长度、大写比例三项做规则型异常标记，再用 9 维特征的 Isolation Forest 给出 0～1 的异常分，最后按分位数划分异常等级。"
        "输入特征如表 3-6 所示（共 9 维），全部做 min-max 归一化后进入孤立森林。"
    )
    r.table(
        "表3-6　异常评论检测的 9 维输入特征",
        ["序号", "特征", "含义", "异常含义（业务解释）"],
        [
            ["1", "text_length", "正文长度", "异常长或异常短，可能是模板/刷屏或极简灌水"],
            ["2", "title_length", "标题长度", "标题异常长，常见于堆关键词"],
            ["3", "exclamation_count", "感叹号个数", "情绪化、促销式表达"],
            ["4", "question_count", "问号个数", "反问、质疑式表达"],
            ["5", "uppercase_ratio", "大写字母占比", "全大写刷屏、情绪激动"],
            ["6", "rating", "星级评分", "极端评分（1 或 5）占比"],
            ["7", "helpful_vote", "有用票数", "与文本质量/互动相关"],
            ["8", "user_review_count", "该用户评论总数", "用户活跃度（刷单用户可能集中评论）"],
            ["9", "product_review_count", "该商品评论总数", "商品热度（爆款商品异常基线需调整）"],
        ],
        font_size=8.5,
        col_align=["c", "l", "l", "l"],
    )

    r.h3("3.2.2　Z-Score 规则检测")
    r.p(
        r"Z-Score 用于刻画单个样本偏离全体的标准差倍数：$z = \frac{x - \mu}{\sigma}$，其中 $\mu$、$\sigma$ 为该特征在全部 494,476 条评论上的均值与标准差。"
        "项目对 text_length、title_length、uppercase_ratio 三个特征计算 z 值，|z| > 3 时在 anomaly_reason 中记录原因。"
        "全量统计中，文本长度 |z|>3 的评论 8,224 条、标题长度 |z|>3 的 8,646 条、大写比例 |z|>3 的 4,845 条。"
        "此外，代码中还把 exclamation_count > 5 记为 exclamation_burst（感叹号突发）。Z-Score 的优点是解释性强、计算简单；"
        "缺点是对长尾分布敏感，且无法发现“单维正常但多维组合异常”的样本，因此需要与 Isolation Forest 结合。"
    )

    r.h3("3.2.3　Isolation Forest 异常评分")
    r.p(
        "Isolation Forest 的核心思想是：异常样本在特征空间中更容易被随机切分孤立，因此到达叶子节点的路径更短。"
        "算法从全量数据中随机抽取 25,600 条作为训练样本，构建 100 棵树（每棵树无放回抽样 256 条，seed=42），"
        "每次随机选一个特征并在其取值范围内随机选一个切分点，递归划分至样本孤立或达到最大深度；"
"对一条评论 $x$，计算它在每棵树中的路径长度 $h(x)$，并转换为异常分："
    )
    r.formula(r"s(x, n) = 2^{-\frac{\mathbb{E}[h(x)]}{c(n)}},\quad c(n) = 2H(n-1) - \frac{2(n-1)}{n}")
    r.p(
        r"其中 $H(i)=\sum_{j=1}^{i}\frac{1}{j}$ 为调和数，$c(n)$ 为 $n$ 个样本二叉搜索树的平均路径长度；$s$ 越接近 1 表示越异常。"
        "实现为 Scala 自实现（未依赖第三方异常检测库），经过真实样本建树并在全量 494,476 条评论上打分，关键代码如代码 3-2 所示。"
    )
    r.code(
        "代码3-2　异常评论检测核心（AnomalyDetectionJob 节选）",
        "// 1) Z-Score：三类可解释规则\n"
        "val zCols = Seq(\"text_length\", \"title_length\", \"uppercase_ratio\")\n"
        "zCols.foreach { c =>\n"
        "  val (mean, sd) = stats(c)   // 均值、标准差\n"
        "  zStats = zStats.withColumn(s\"zscore_$c\", (col(c) - mean) / if (sd == 0) 1.0 else sd)\n"
        "}\n"
        "// 2) Isolation Forest：100 棵树、每棵树 256 条真实样本、seed=42、9 维 min-max 特征\n"
        "val forest = buildForest(trainSample, nTrees = 100, sampleSize = 256, seed = 42L)\n"
        "val ifUdf = udf { (v: Seq[Double]) =>\n"
        "  val e = forest.map(t => pathLength(t, v)).sum / forest.length\n"
        "  1.0 * math.pow(2.0, -e / cFactor(256))\n"
        "}\n"
        "// 3) 分级：P85=0.4493 为 medium，P95=0.5148 为 high；原因拼接 zscore / isolation_forest / exclamation_burst\n"
        "val q = scored.stat.approxQuantile(\"anomaly_score\", Array(0.85, 0.95), 0.01)\n"
        "val scoredLvl = scored.withColumn(\"anomaly_level\",\n"
        "  when(col(\"anomaly_score\") >= q(1), lit(\"high\"))\n"
        "    .when(col(\"anomaly_score\") >= q(0), lit(\"medium\")).otherwise(lit(\"normal\")))",
    )

    r.h3("3.2.4　检测结果与分级")
    r.p(
        "异常分与等级分布如表 3-7 所示：494,476 条评论中 normal 416,886 条（84.31%）、medium 49,016 条（9.91%）、"
        "high 28,574 条（5.78%），≥medium 的异常线索共 77,590 条（15.69%）。异常分均值 0.3967、中位数 0.3805、"
        "P99 为 0.6157、最大 0.8154；medium 与 high 的分界阈值为 P85=0.4493 与 P95=0.5148。"
        "异常原因分布（仅统计 medium/high 的 77,590 条，表 3-8）显示：仅由孤立森林判出的 56,323 条（72.6%），"
        "文本长度 Z-Score + 孤立森林 6,968 条（9.0%），标题长度 Z-Score + 孤立森林 6,072 条（7.8%），"
        "大写比例 Z-Score + 孤立森林 4,289 条（5.5%），孤立森林 + 感叹号突发 2,677 条（3.5%），三类及以上组合的约 0.8%。"
        "这说明大多数异常来自多维组合，而非单一维度；仅看文本长度或大写比例会漏掉组合异常。"
    )
    r.table(
        "表3-7　异常评论等级与分数分布（N = 494,476）",
        ["等级", "评论数", "占比", "异常分区间", "平均异常分", "说明"],
        [
            ["normal", "416,886", "84.31%", "0.3288～0.4493", "0.3753", "正常范围"],
            ["medium", "49,016", "9.91%", "0.4493～0.5148", "0.4772", "中等异常线索（≥P85）"],
            ["high", "28,574", "5.78%", "0.5148～0.8154", "0.5707", "高异常线索（≥P95）"],
            ["合计", "494,476", "100.00%", "0.3288～0.8154", "0.3967", "中/高异常线索 77,590 条（15.69%）"],
        ],
        font_size=8.5,
        col_align=["c", "c", "c", "c", "c", "l"],
    )
    r.table(
        "表3-8　异常原因组合分布（仅 medium/high，共 77,590 条）",
        ["异常原因组合（anomaly_reason）", "评论数", "占异常线索比例", "解读"],
        [
            ["isolation_forest", "56,323", "72.6%", "多维组合离群，但无单维 |z|>3"],
            ["text_length_zscore|isolation_forest", "6,968", "9.0%", "文本长度异常 + 多维离群"],
            ["title_length_zscore|isolation_forest", "6,072", "7.8%", "标题长度异常 + 多维离群"],
            ["uppercase_ratio_zscore|isolation_forest", "4,289", "5.5%", "大写比例过高 + 多维离群"],
            ["isolation_forest|exclamation_burst", "2,677", "3.5%", "感叹号 >5 + 多维离群"],
            ["text_length_zscore|title_length_zscore|isolation_forest", "623", "0.8%", "文本与标题双超长 + 多维离群"],
            ["text_length_zscore|isolation_forest|exclamation_burst", "366", "0.5%", "长文 + 感叹号 + 多维离群"],
            ["uppercase_ratio_zscore|isolation_forest|exclamation_burst", "98", "0.1%", "大写 + 感叹号 + 多维离群"],
            ["其他组合", "175", "0.2%", "包括标题+大写、四维组合等"],
        ],
        font_size=8,
        col_align=["l", "c", "c", "l"],
    )
    r.figure("3-2", "异常评论检测与近重复检测作业运行日志截图", "Spark 作业输出（exp2 IfForest trained: trees=100, samples=25600, features=9；exp3 duplicate pairs 统计；批次号等），可附一两条告警示例。")

    r.h3("3.2.5　典型异常样本与结果解释")
    r.p(
        "表 3-9 列出异常分最高的 5 条评论。可以看到，它们并非“短小灌水”，而是数千字符的详细长评（文本长度 Z-Score + 孤立森林 + 感叹号突发）。"
        "这提醒我们：异常分高只说明“形态上少见”，不等于“虚假评论”。长文详评往往是真实用户认真撰写的体验，"
        "其“异常”来自长度与标点的极端组合。因此异常检测结果只能作为人工复核的排序线索，不能直接作为删除或处罚依据。"
    )
    r.table(
        "表3-9　高异常分评论示例（Top 5）",
        ["parent_asin", "星级", "异常分", "等级", "异常原因", "标题（截断）", "正文预览（截断）"],
        [
            ["B07BVMSMRN", "3.0", "0.815", "high", "text_length_zscore|isolation_forest|exclamation_burst", "Fascinating... but not quite there yet.", "The LG HU80KA is one really peculiar projector for numerous reasons…"],
            ["B08J9PKJ4D", "1.0", "0.808", "high", "text_length_zscore|isolation_forest|exclamation_burst", "Whoa Boy. Settle In For This Story I'm A…", "So I wanted to build my 2 kids a computer. My goal was to go with mid-tier items…"],
            ["B00BWH2V6Q", "5.0", "0.808", "high", "text_length_zscore|isolation_forest|exclamation_burst", "Extraordinary lens, especially for the p…", "Purchased on 12/23/2014, although not via Amazon. (A direct dealer…)…"],
            ["B007G51UWY", "3.0", "0.804", "high", "text_length_zscore|isolation_forest|exclamation_burst", "Down to Earth, No Eye-Candy Review", "Well, I decided to finally take the plunge and upgrade from a 1998 year…"],
            ["B0BHHQTDP9", "5.0", "0.800", "high", "text_length_zscore|isolation_forest|exclamation_burst", "Firstrend's Customer Service is what you…", "So this is my first security system. When you first start looking for your system…"],
        ],
        font_size=7.5,
        col_align=["l", "c", "c", "c", "l", "l", "l"],
    )
    r.p(
        "从业务解释角度，异常评论可以分三类使用：① 文本形态异常（超长、全大写、感叹号密集）——提示人工抽看，判断是否为情绪化长评或"
        "营销文案；② 与评分/互动明显不匹配——提示“评分与文本不一致”的线索；③ 与用户/商品风险叠加——在商品风险评分中作为"
        "anomaly_ratio 维度参与计算。任何一类都不应单独作为“虚假评论”结论。"
    )

    # ------------------------------------------------------------------ 3.3
    r.h2("3.3　近重复评论识别")
    r.h3("3.3.1　方法设计")
    r.p(
        "项目采用三种互补方法：① SHA1 精确重复：对规范化后的文本计算 SHA1，同一 SHA1 的评论两两配对；"
        "② SimHash 近似重复：把文本按 3-gram 滑动窗口切分，对每个 n-gram 计算 64 位哈希并按位累加，生成 64 位 SimHash 指纹；"
        r"再用 $4\times 16$ 位分段 LSH 找回候选对，按汉明相似度 $\mathrm{sim}_{\mathrm{Ham}}(a,b) = 1 - \frac{d_{\mathrm{Ham}}(a,b)}{64} \geq 0.80$ 筛选；"
        "③ MinHash-LSH：对文本词袋（小写、按非字母数字切分、长度 ≥3 的词去重）用 16 个不同种子的哈希函数取最小值构成签名，"
        r"签名按 $4\times 4$ 分带做 LSH 候选，最后用真实词袋 Jaccard 相似度 $J(A,B) = \frac{|A \cap B|}{|A \cup B|} \geq 0.55$ 判定。"
        "三种方法的结果合并为 duplicate_review_pairs 表（73,989 对，涉及 69,376 条不同评论），其中 37,992 对跨商品（占 51.3%），"
        "616 对为同一用户。方法参数如表 3-10 所示。"
    )
    r.table(
        "表3-10　三路近重复检测方法与结果",
        ["方法", "判定方式 / 阈值", "评论对数量", "占比", "相似度范围（min/mean/max）", "说明"],
        [
            ["SHA1", "text_sha1 完全相同（精确重复）", "39,001", "52.7%", "1.000 / 1.000 / 1.000", "文本规范化后内容完全一致"],
            ["SimHash", "64 位指纹，4×16 位 LSH 候选，汉明相似度 ≥0.80", "33,016", "44.6%", "0.812 / 0.838 / 1.000", "文本长度 ≥30；捕捉近似改写/模板"],
            ["MinHash", "16 个哈希签名，4×4 分带 LSH 候选，Jaccard ≥0.55", "1,972", "2.7%", "0.550 / 0.691 / 1.000", "词袋级重叠，区分“部分相似”与完全重复"],
            ["合计", "三路合并（同对不重复计数）", "73,989", "100%", "—", "涉及 69,376 条评论；跨商品 37,992 对"],
        ],
        font_size=7.8,
        col_align=["l", "l", "c", "c", "l", "l"],
    )
    r.code(
        "代码3-3　近重复评论检测核心（DuplicateReviewJob 节选）",
        "// SHA1 精确重复：按 text_sha1 分组，组内两两配对\n"
        "val exactDup = base.groupBy(\"text_sha1\").count().filter($\"count\" >= 2)\n"
        "// SimHash：3-gram + 64 位指纹；4×16 bit 分带 LSH 候选；汉明相似度 ≥0.80\n"
        "def simhash(s: String): Long = { /* 64 位按位累加 */ ... }\n"
        "val simUdf = udf((a: Long, b: Long) => 1.0 - java.lang.Long.bitCount(a ^ b) / 64.0)\n"
        "// MinHash：16 个独立哈希签名，4 band × 4 hash；真实词袋 Jaccard ≥0.55\n"
        "val minhashUdf = udf { (tokens: Seq[String]) =>\n"
        "  (0 until 16).map(i => tokens.map(t => Math.floorMod(hash(t, i), Int.MaxValue)).min)\n"
        "}\n"
        "val jaccardUdf = udf((a: String, b: String) => {\n"
        "  val sa = a.toLowerCase.split(\"\\\\W+\").filter(_.length >= 3).toSet\n"
        "  val sb = b.toLowerCase.split(\"\\\\W+\").filter(_.length >= 3).toSet\n"
        "  sa.intersect(sb).size.toDouble / sa.union(sb).size\n"
        "})\n"
        "// 三路结果 union 为 duplicate_review_pairs（review_id 与 RAG/异常检测同一 ID 空间）",
    )

    r.h3("3.3.2　检测结果与分析")
    r.p(
        "从数量看，精确重复（SHA1）占 52.7%，是近重复的主体；SimHash 捕捉到 33,016 对相似度 0.81～1.00 的近似文本，"
        "MinHash 捕捉到 1,972 对词袋 Jaccard 0.55～1.00 的部分相似文本。部分示例见表 3-11。"
        "需要客观看待这些数字：① 近重复不等于刷单——同一用户在不同商品下复制同样的话、或商品描述中的通用句（如“good price works great”）"
        "都可能形成重复；② 跨商品重复（51.3%）更值得关注，因为它可能意味着同一模板被用于多个商品；③ 近重复对只表示"
        "“文本相似”，要判断是否存在组织化刷评，还需要结合用户、时间、商品与图像等证据。"
        "在商品风险评分中，duplicate_ratio（该商品评论中参与近重复的比例）作为一个 0～1 的维度参与计算。"
    )
    r.table(
        "表3-11　近重复评论对示例",
        ["方法", "相似度", "评论 1（截断）", "评论 2（截断）", "观察"],
        [
            ["SHA1", "1.000", "good price works great", "Good price works great", "仅大小写不同，规范化后内容一致"],
            ["SimHash", "0.844", "Pretty good picture. VHS quality, so don't expect mirac…", "updated 07/18/2012: purchased a similar product from Sh…", "模板化改写，长度 ≥30"],
            ["MinHash", "0.667", "Great speaker upgrade for my motorcycle!", "GREAT SPEAKERS FOR A MOTORCYCLE UPGRADE", "词袋重叠高但句式不同"],
        ],
        font_size=8,
        col_align=["l", "c", "l", "l", "l"],
    )

    # ------------------------------------------------------------------ 3.4
    r.h2("3.4　用户异常行为检测")
    r.h3("3.4.1　样本充分性分层")
    r.p(
        "用户异常行为检测旨在从评论频率、突发性、评分模式与跨商品广度四个维度识别行为异常候选用户。"
        "本数据集的评论分布具有显著长尾特征：475,101 名用户共产生 494,476 条评论，人均 1.0408 条，"
        "其中 458,362 人（96.48%）仅 1 条评论、14,817 人（3.12%）仅 2 条评论。"
        "对于仅有 1～2 条评论的用户，单次购买与评价不足以构成稳定行为证据，因此模型首先按评论数 $n_u$ 划分四级样本充分性，"
        "并以置信权重 $c_u$ 控制评分权限："
    )
    r.formula(
        r"c_u = \begin{cases} 0, & n_u \leq 2 \\ 0.5, & 3 \leq n_u \leq 5 \\ "
        r"0.8, & 6 \leq n_u \leq 10 \\ 1.0, & n_u \geq 11 \end{cases}"
    )
    r.p(
        "当 $n_u \leq 2$ 时，用户被单独标记为“证据不足”（insufficient），不进入风险分级；"
        "当 $3 \leq n_u \leq 5$ 时，置信权重为 0.5，最高可能得分不超过 0.5，仅用于低置信度观察；"
        "$n_u \geq 6$ 的用户方可进入初步评估或综合判断。分位数归一化的参数仅在 $n_u \geq 3$ 的可评估用户集合上估计，"
        "四个证据层级的规模与权限如表 3-12 所示。"
    )
    r.table(
        "表3-12　样本充分性分层与置信权重",
        ["评论数", "证据层级（evidence_level）", "置信权重 $c_u$", "判定权限", "用户数", "占比"],
        [
            ["1～2 条", "insufficient（证据不足）", "0.0", "不判定风险，单独成级", "473,179", "99.60%"],
            ["3～5 条", "low_confidence（低置信度观察）", "0.5", "保留观察，不达中/高风险", "1,868", "0.39%"],
            ["6～10 条", "preliminary（初步评估）", "0.8", "可进行初步风险评估", "48", "0.01%"],
            ["≥ 11 条", "reliable（综合判断）", "1.0", "按四维特征综合判定", "6", "0.00%"],
        ],
        font_size=8,
        col_align=["c", "l", "c", "l", "c", "c"],
    )

    r.h3("3.4.2　四维行为特征与风险评分模型")
    r.p(
        "对任意连续特征 $x$，在可评估用户集合上取 5% 与 95% 分位数 $q_{0.05}$、$q_{0.95}$，"
        "定义截断线性归一化函数："
    )
    r.formula(
        r"\mathrm{Pct}_{5,95}(x) = \mathrm{clip}\!\left(\frac{x - q_{0.05}}{q_{0.95} - q_{0.05}},\, 0,\, 1\right)"
    )
    r.p(
        r"其中 $q_{0.95}-q_{0.05} \leq 0$ 时分母取 1。以 $n_u$ 表示用户评论数、"
        r"$\Delta t_u = (t_u^{\max} - t_u^{\min}) / 86400000$ 表示活跃跨度（天）、"
        r"$m_u$ 表示涉及的不同商品数、$\bar{r}_u$ 与 $\sigma_u^2$ 分别表示平均评分与评分方差，"
        "四个行为维度定义如下："
    )
    r.formula(
        r"F_u = \mathrm{Pct}_{5,95}\!\left(\frac{n_u}{\max(\Delta t_u,\, 7)}\right),\quad "
        r"A_u = \mathrm{Pct}_{5,95}(m_u)"
    )
    r.formula(
        r"S_u^{\mathrm{short}} = \frac{c_u^{\mathrm{short}}}{\max(n_u - 1,\, 1)},\quad "
        r"S_u^{24\mathrm{h}} = \frac{c_u^{24\mathrm{h}}}{\max(n_u,\, 1)},\quad "
        r"B_u = \max\!\left(\mathrm{Pct}_{5,95}(S_u^{\mathrm{short}}),\, \mathrm{Pct}_{5,95}(S_u^{24\mathrm{h}})\right)"
    )
    r.formula(
        r"P_u = \min\!\left(\frac{|\bar{r}_u - 3|}{2}\cdot\left(1 - \min(\sigma_u^2,\, 1)\right)"
        r"\cdot \min\!\left(\frac{n_u}{10},\, 1\right),\, 1\right)"
    )
    r.p(
        "其中 $c_u^{\mathrm{short}}$ 为相邻评论间隔小于 1 小时的次数、$c_u^{24\mathrm{h}}$ 为 24 小时内最大评论数。"
        "突发维 $B_u$ 对两路同源信号取较大值而非相加；评分极端维 $P_u$ 引入 $\min(n_u/10,1)$ 的样本量阻尼；"
        "频率维分母下限设为 7 天；跨商品广度 $A_u$ 与频率解耦，仅作为低权重辅助维度。"
        "综合风险分定义为："
    )
    r.formula(
        r"R_u = c_u \times \left(0.25 F_u + 0.35 B_u + 0.30 P_u + 0.10 A_u\right)"
    )
    r.p(
        "权重设置依据为：短时间集中评论是最直接的行为突发信号，取 0.35；极端评分模式与评论频率分别为次强线索，"
        "取 0.30 与 0.25；跨商品广度作为背景特征取 0.10。"
        "按 $R_u$ 划分等级：低风险 $0.40 \leq R_u < 0.55$、中风险 $0.55 \leq R_u < 0.70$、高风险 $R_u \geq 0.70$；"
        "$R_u < 0.40$ 记为正常，证据不足用户不参与该分级。核心实现如代码 3-4 所示。"
    )
    r.code(
        "代码3-4　用户异常风险评分（UserAnomalyJob 节选）",
        "// 1) 分位数只在评论数>=3 的可评估用户上估计，避免被单评论用户压成退化阈值\n"
        "val evalBase = base.filter(col(\"n_reviews\") >= 3)\n"
        "def pctScore(name: String, src: DataFrame): Column = {\n"
        "  val q = src.stat.approxQuantile(name, Array(0.05, 0.95), 0.01)\n"
        "  greatest(least(((col(name) - q(0)) / span).cast(\"double\"), lit(1.0)), lit(0.0))\n"
        "}\n"
        "// 2) 突发取较大值（避免 short_interval 与 24h 集中重复计分）；评分模式乘样本阻尼\n"
        "val bScore = greatest(pctScore(\"short_interval_ratio\", evalBase),\n"
        "                      pctScore(\"max_24h_ratio\", evalBase))\n"
        "val pScore = abs(col(\"avg_rating\") - 3.0) / 2.0 *\n"
        "  (1.0 - least(col(\"rating_variance\"), 1.0)) * least(col(\"n_reviews\") / 10.0, 1.0)\n"
        "// 3) 样本充分性置信权重：1~2条=0，3~5条=0.5，6~10条=0.8，>=11条=1.0\n"
        "val confidence = when($\"n_reviews\" <= 2, 0.0).when($\"n_reviews\" <= 5, 0.5)\n"
        "  .when($\"n_reviews\" <= 10, 0.8).otherwise(1.0)\n"
        "val userRisk = confidence * (0.25*fScore + 0.35*bScore + 0.30*pScore + 0.10*aScore)\n"
        "val anomalyLevel = when($\"evidence_level\" === \"insufficient\", \"insufficient\")\n"
        "  .when(userRisk >= 0.70, \"high\").when(userRisk >= 0.55, \"medium\")\n"
        "  .when(userRisk >= 0.40, \"low\").otherwise(\"normal\")\n"
        "// 4) 输出四维贡献、raw_risk_score、confidence_weight、triggered_rules 与 rule_detail",
    )

    r.h3("3.4.3　检测结果")
    r.p(
        "在 475,101 名用户上运行该模型，等级分布如表 3-13 所示：证据不足 473,179 人（99.60%）、"
        "正常 1,916 人（0.40%）、低风险 3 人、中风险 3 人、高风险 0 人，异常候选用户合计 6 人。"
        "本批数据中不存在同时满足 $n_u \geq 3$ 与 $R_u \geq 0.70$ 的用户，故高风险等级为 0 人。"
        "对 1,922 名可评估用户统计风险分数直方图：$[0,0.1)$ 有 1,207 人、$[0.1,0.2)$ 有 417 人、"
        "$[0.2,0.3)$ 有 200 人、$[0.3,0.4)$ 有 92 人、$[0.4,0.5)$ 有 1 人、$[0.5,0.6)$ 有 2 人、"
        "$[0.6,0.7)$ 有 3 人，$[0.7,1.0]$ 为 0 人。"
    )
    r.table(
        "表3-13　用户异常等级分布（N = 475,101）",
        ["等级", "用户数", "占比", "$R_u$ 区间", "说明"],
        [
            ["insufficient", "473,179", "99.60%", "0.0000（不判定）", "仅 1～2 条评论，证据不足"],
            ["normal", "1,916", "0.40%", "$[0.0000, 0.4000)$", "可评估且未达低风险阈值"],
            ["low", "3", "0.00%", "$[0.4000, 0.5500)$", "低风险候选"],
            ["medium", "3", "0.00%", "$[0.5500, 0.7000)$", "中风险候选"],
            ["high", "0", "0.00%", "$[0.7000, 1.0000]$", "本批数据无样本充分的高风险用户"],
        ],
        font_size=8.5,
        col_align=["c", "c", "c", "c", "l"],
    )
    r.p(
        "在 1,922 名可评估用户中，四维平均分为 $F_u$ 0.1369、$B_u$ 0.3615、$P_u$ 0.1717、$A_u$ 0.1449；"
        "平均评论数 3.37 条、平均跨商品数 3.31 个。触发规则命中统计如表 3-14 所示，"
        "各规则组合呈现出较明显的区分度。"
    )
    r.table(
        "表3-14　可评估用户触发规则命中统计（1,922 人）",
        ["规则代码", "含义", "命中人数", "占可评估用户比例"],
        [
            ["burst_reviews", "短时密集评论（$B_u \geq 0.70$）", "282", "14.67%"],
            ["wide_coverage", "跨商品覆盖广（$A_u \geq 0.70$）", "143", "7.44%"],
            ["high_frequency", "评论频率高（$F_u \geq 0.70$）", "142", "7.39%"],
            ["extreme_rating_pattern", "极端评分模式（$P_u \geq 0.50$）", "34", "1.77%"],
            ["high_24h_burst", "24 小时内评论 ≥5 条", "1", "0.05%"],
            ["composite_high", "综合风险分 ≥0.60", "3", "0.16%"],
        ],
        font_size=8.5,
        col_align=["l", "l", "c", "c"],
    )
    r.p(
        "风险分最高的 6 名候选用户如表 3-15 所示。以第一名 AH6BX5GMWJG3QB… 为例：6 条评论、跨 6 个商品、"
        "24h 内集中 4 条（67%）、短间隔占比 0.20，四维得分为 $F_u = 1.0$、$B_u = 1.0$、$P_u = 0.4736$、$A_u = 1.0$，"
        "置信权重 $c_u = 0.8$，按综合风险分公式计算："
    )
    r.formula(
        r"R_u = 0.8 \times \left(0.25 \times 1.0 + 0.35 \times 1.0 + 0.30 \times 0.4736 + 0.10 \times 1.0\right) = 0.6737"
    )
    r.p(
        "对应四维加权贡献分别为 $0.25\times 1.0\times 0.8 = 0.200$、$0.35\times 1.0\times 0.8 = 0.280$、"
        "$0.30\times 0.4736\times 0.8 = 0.114$、$0.10\times 1.0\times 0.8 = 0.080$，可逐项解释风险分构成。"
    )
    r.table(
        "表3-15　风险分最高的 6 名候选用户（含四维贡献）",
        ["用户 ID（前14位）", "评论数", "商品数", "原始分", "置信权重", "最终分", "等级", "触发规则"],
        [
            ["AH6BX5GMWJG3QB", "6", "6", "0.8421", "0.8", "0.6737", "中风险", "burst_reviews|high_frequency|wide_coverage|composite_high"],
            ["AGI5NFT4QKD57W", "7", "1", "0.8100", "0.8", "0.6480", "中风险", "burst_reviews|high_24h_burst|extreme_rating_pattern|high_frequency|composite_high"],
            ["AFTZWAK3ZHAPCN", "12", "11", "0.6407", "1.0", "0.6407", "中风险", "extreme_rating_pattern|high_frequency|wide_coverage|composite_high"],
            ["AFDHSQUHAS4TNL", "6", "6", "0.6494", "0.8", "0.5195", "低风险", "burst_reviews|extreme_rating_pattern|wide_coverage"],
            ["AHZDRM3HOZLSWF", "7", "7", "0.6367", "0.8", "0.5093", "低风险", "extreme_rating_pattern|high_frequency|wide_coverage"],
            ["AEUMMLWQFAJOZ3", "6", "6", "0.5033", "0.8", "0.4027", "低风险", "high_frequency|wide_coverage"],
        ],
        font_size=7.5,
        col_align=["l", "c", "c", "c", "c", "c", "c", "l"],
    )

    r.h3("3.4.4　可解释性与口径边界")
    r.p(
        "系统在用户页面提供完整的解释链路：点击任一候选用户的“行为证据”可打开详情抽屉，查看"
        "原始分与置信权重的乘积、四维分项得分与加权贡献条形图、具体触发规则及数值明细（如“24h 集中=4/6(67%)；"
        "短间隔占比=0.2；评分=4.83 星/方差 0.14；跨商品=6；样本置信权重=0.8”），以及该用户的评论时间线"
        "（日期、商品、星级、距上一条评论的小时数与正文预览）。页面呈现的是可复核的行为证据，而非简单的风险标签。"
    )
    r.p(
        "口径边界必须明确：① 数据集没有真实刷评标签，不能计算刷评识别准确率，也不能证明用户实际刷评；"
        "② 样本充分性阈值（1～2 / 3～5 / 6～10 / ≥11）与四维权重（0.25 / 0.35 / 0.30 / 0.10）为基于数据分布与业务解释的初始设定，"
        "尚未通过人工标注验证最优性；③ 99.60% 的用户仅有 1～2 条评论而被标记为证据不足，可评估用户仅 1,922 人，"
        "若业务需要更细粒度的用户风险分层，需要采集更长时间跨度的用户行为数据（如浏览、购买、退货），"
        "而非在 1～2 条评论上强行判定。"
    )
