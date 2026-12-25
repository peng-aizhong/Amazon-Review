# -*- coding: utf-8 -*-
"""第4章 图分析、商品风险评估与趋势预测"""


def write(r):
    r.h1("4　图分析、商品风险评估与趋势预测")
    r.p(
        "本章把分析视角从单条评论扩展到“用户—商品”关系与商品整体：先以 GraphX 构建用户—商品二部图并用 Louvain 做社区发现，"
        "随后把异常评论、近重复、异常用户、低评分、评分波动、评论突增"
        "六个维度融合为商品质量风险分；最后以商品月度评论量为目标做趋势预测，并给出模型对比与特征解释。"
    )

    # ------------------------------------------------------------------ 4.1
    r.h2("4.1　用户—商品关系图构建")
    r.h3("4.1.1　图数据模型与规模")
    r.p(
        "图模型为二部图 G=(V_U ∪ V_P, E)：用户节点 V_U（475,101 个）与商品节点 V_P（21,164 个）构成 496,265 个节点；"
        "若用户 u 评论过商品 p，则在 u 与 p 之间连一条无向边，边权 w(u,p) 为该用户对该商品的评论次数。"
        "边表由 reviews 聚合得到，去重后 494,031 条边（其中权重 1 的 493,611 条、2 的 403 条、3 的 13 条、4 的 2 条、5 的 1 条）。"
        "节点 ID 采用 zipWithUniqueId 生成，避免 31 位哈希冲突；用户节点 name 保留 user_id，商品节点 name 保留 parent_asin，"
        "便于与异常检测、风险评分的结果表回连。图规模如表 4-1 所示。"
    )
    r.table(
        "表4-1　用户—商品图数据模型与规模",
        ["项目", "数量", "来源/说明"],
        [
            ["用户节点", "475,101", "reviews 表中 user_id 去重"],
            ["商品节点", "21,164", "product_metadata 中 parent_asin（与 reviews 中一致）"],
            ["节点总数", "496,265", "graph_node_results 行数"],
            ["唯一边数", "494,031", "graph_edge_results 行数；493,611 条权重为 1"],
            ["最大节点度", "4,775", "热门商品节点（B08RD8K7ZG 等）"],
            ["平均度（用户）", "1.036", "graph_risk_by_type 中正常用户平均度"],
            ["社区数", "19,978", "graph_community_results 行数"],
        ],
        font_size=8.5,
        col_align=["l", "c", "l"],
    )

    r.h3("4.1.2　节点度与结构特征")
    r.p(
        "用户节点的度表示该用户评论过的不同商品数。按度分组统计（表 4-2）：关联 1 个商品的用户 458,703 人（96.5%）、"
        "平均风险分 0.0000、中高风险用户 1 人；关联 2～3 个商品的用户 15,984 人，平均风险分 0.0106、中高风险 0 人；"
        "关联 4 个及以上商品的用户 414 人，平均风险分 0.1200、中高风险 2 人。按用户类型对比（表 4-3）：正常用户 475,098 人、"
        "平均度 1.040；中高风险用户仅 3 人、平均度 6.000，约为正常用户的 5.8 倍。按 3.4 节样本充分性分层，绝大多数只有 1～2 条评论的用户归入“证据不足”，不计入中高风险。小样本下的平均度差异只能作为观察线索，不能据此认定跨商品评论即刷单。"
    )
    r.table(
        "表4-2　用户节点度分组与风险（graph_risk_by_degree）",
        ["度分组", "用户数", "平均 user_risk_score", "中高风险用户数", "占该组比例"],
        [
            ["A 关联 1 个商品", "458,703", "0.0000", "1", "0.0002%"],
            ["B 关联 2～3 个商品", "15,984", "0.0106", "0", "0%"],
            ["C 关联 4 个及以上商品", "414", "0.1200", "2", "0.48%"],
            ["合计", "475,101", "—", "3", "0.0006%"],
        ],
        font_size=8.5,
        col_align=["l", "c", "c", "c", "c"],
    )
    r.table(
        "表4-3　正常用户与中高风险用户的平均度对比（graph_risk_by_type）",
        ["用户类型", "用户数", "占比", "平均度", "说明"],
        [
            ["A 正常用户", "475,098", "99.9994%", "1.040", "user_risk_score 未达 medium，含证据不足用户"],
            ["B 中高风险用户", "3", "0.0006%", "6.000", "anomaly_level ∈ {medium, high}"],
        ],
        font_size=8.5,
        col_align=["l", "c", "c", "c", "l"],
    )

    # ------------------------------------------------------------------ 4.2
    r.h2("4.2　Louvain 社区发现")
    r.h3("4.2.1　算法思想与实现")
    r.p(
        "Louvain 算法以模块度 Q 为优化目标：Q = Σ_c [Σin_c/(2m) − (Σtot_c/(2m))²]，其中 Σin_c 为社区 c 内部的边权之和，"
        "Σtot_c 为社区 c 内所有节点度数之和，m 为总边权。算法分两阶段交替进行：① 把每个节点移动到使 ΔQ 最大的邻居社区"
        "（要求增益为正）；② 将同一社区的节点合并为超节点，重建网络后重复。项目在 GraphX 上自实现 Louvain，并加入两项"
        "工程处理：a) 在真实图计算前先对小图（两个稠密团 + 一条弱桥）做自检，确保“两个团不被合并成一个社区”；"
        "b) 同步批量更新时，同一社区的节点可能互相选择不同目标导致标签振荡，因此把（原社区，目标社区）视为合并边，"
        "对社区小图求连通分量并把同分量社区归并到最小编号，保证社区“只合并不分裂”、迭代可收敛。核心代码如代码 4-1 所示。"
    )
    r.code(
        "代码4-1　Louvain 迭代与社区合并（GraphCommunityJob 节选）",
        "// 1) 计算每个节点的度、每个社区的强度 Σtot\n"
        "val neighByComm = current.aggregateMessages[Array[(Long, Double)]](\n"
        "  ctx => { ctx.sendToSrc(Array((ctx.dstAttr, ctx.attr)));\n"
        "           ctx.sendToDst(Array((ctx.srcAttr, ctx.attr))) },\n"
        "  (a, b) => a ++ b).map { ... groupBy community -> sum weight ... }\n"
        "// 2) 对每个节点评估邻居社区的 ΔQ，取最大正增益\n"
        "val gain = (wB - wOwn) / m - k * (sB - sA) / (2.0 * m * m)\n"
        "// 3) 避免同步更新振荡：把 (原社区, 目标社区) 作为合并边，连通分量取最小标签\n"
        "val mergeEdges = ownByVertex.filter { case (_, (own, best)) => own != best }\n"
        "val cg = Graph.fromEdges[Long, Double](mergeEdges, 0L).connectedComponents()\n"
        "val canon = cg.vertices.collect().toMap\n"
        "val nextVertices = ownByVertex.map { case (id, (own, _)) => (id, canon.getOrElse(own, own)) }\n"
        "// 4) 模块度 Q 与自检（两个团必须分开）\n"
        "def modularity(g: Graph[Long, Double], m: Double): Double = /* Σ_c [Σin/(2m) - (Σtot/(2m))^2] */\n"
        "val testOk = selfTest(spark)   // true",
    )

    r.h3("4.2.2　社区发现结果")
    r.p(
        "GraphX 作业在 496,265 个节点、494,031 条边上运行 Louvain，自检通过后得到 19,978 个社区。社区规模分布极不均衡："
        "最大社区（编号 0）包含 295,794 名用户与 1,162 个商品（合计 296,956 个节点，占全部节点的 59.8%），"
        "其后是若干以单个热门商品为核心的社区（如 456 节点、420 节点、404 节点），其余大量社区规模很小。"
        "这种“一个巨型连通社区 + 大量星型小社区”的结构，与二部图数据特点一致：多数商品只有少量评论，"
        "而热门商品连接了大量用户，Louvain 在稀疏图上会把连通紧密的部分合并成一个大社区。"
        "规模最大的 5 个社区如表 4-4 所示。"
    )
    r.table(
        "表4-4　规模最大的 5 个社区（graph_community_results）",
        ["社区编号", "用户数", "商品数", "节点总数", "平均商品评分", "低评分率", "特征"],
        [
            ["0", "295,794", "1,162", "296,956", "4.13", "15.8%", "巨型混合社区，占全部节点 59.8%"],
            ["363", "455", "1", "456", "4.33", "11.3%", "单商品星型社区，口碑较好"],
            ["1661", "419", "1", "420", "4.56", "8.0%", "单商品星型社区，高口碑"],
            ["818", "403", "1", "404", "1.98", "73.2%", "单商品星型社区，低评分率极高"],
            ["127", "363", "1", "364", "3.43", "35.0%", "单商品星型社区，口碑偏差"],
        ],
        font_size=8.2,
        col_align=["c", "c", "c", "c", "c", "c", "l"],
    )

    r.h3("4.2.3　社区风险汇总")
    r.p(
        "GraphRiskSummaryJob 将用户异常结果、用户社区归属与节点度合并，输出三张汇总表：① graph_risk_by_degree（表 4-2）；"
        "② graph_risk_by_type（表 4-3）；③ graph_community_risk：按社区汇总中高风险用户数（表 4-5）。"
        "此外还输出 graph_mixed_products（50 条）：在社区中识别“同时包含高异常用户与商品”的混合风险社区，例如社区 15088 的 Logitech K270 键鼠套装、"
        "社区 37822 的 DIGITUS 模块化插座等。按 3.4 节用户风险分级，仅巨型社区 0 含 3 名中高风险用户，其余社区均为 0。"
        "需要强调：社区只是把“可能相关的用户与商品”聚在一起，社区异常占比低并不等于没有风险，但可作为人工复核的优先区域。"
    )
    r.table(
        "表4-5　社区中高风险用户汇总（graph_community_risk）",
        ["社区编号", "用户数", "中高风险用户数", "异常占比", "备注"],
        [
            ["0", "295,794", "3", "0.001%", "巨型社区，其余社区中高风险用户数均为 0"],
        ],
        font_size=8.5,
        col_align=["c", "c", "c", "c", "l"],
    )
    r.p(
        "从应用角度看，社区发现的价值体现在两点：一是把原本散落在评论、用户、商品上的风险线索聚合成“群体”，"
        "为 graph_risk 和商品风险评分提供社区上下文；二是揭示“同一商品被大量用户集中评价”的社区形态（如社区 818，403 名用户只评价 1 个商品、"
        "平均评分 1.98、低评分率 73.2%），这种社区在业务上值得进一步核对商品本身是否存在质量问题或集中评价行为。"
        "社区发现结果与用户风险分是相互独立的证据层次：社区形态反映关系结构，用户风险分反映个体行为，两者不能互相替代。"
    )

    # ------------------------------------------------------------------ 4.3
    r.h2("4.3　商品质量风险评估")
    r.h3("4.3.1　六维指标体系")
    r.p(
        "商品风险评分把评论层的异常、近重复、用户异常与商品自身的评分表现融合为六个 0～1 的维度（表 4-6）："
        "anomaly_ratio（异常评论比例，异常等级 medium/high 的评论数 / 评论总数）、duplicate_ratio（参与近重复的评论数 / 评论总数）、"
        "user_risk_ratio（异常用户数 / 该商品的不同评论用户数，异常用户定义为 user_risk_score ≥ 0.55）、"
        "low_rating_ratio（低评分 1～2 星占比）、rating_variance_score（评分方差 / 4，截断到 1）、"
        "burst_score（评论突增分：每日评论数 / 近 30 日日均值的突增比取 P95 后除以 5，截断到 1）。"
        "六个维度分别做 min-max 归一化后等权相加取平均，得到 0～1 的 product_risk_score。"
        "风险原因字段 risk_reason 列出归一化值 >0.6 的维度（如 high_anomaly_ratio|low_rating|review_burst），便于解释与复核。"
        "计算逻辑如代码 4-2 所示。"
    )
    r.formula(r"S_p = \frac{1}{6}\sum_{i=1}^{6}\tilde{x}_{p,i}")
    r.p("其中 $\tilde{x}_{p,i} \in [0,1]$ 为第 $i$ 个维度经 min-max 归一化后的取值，六维定义如表 4-6 所示。")
    r.table(
        "表4-6　商品质量风险六维指标定义",
        ["维度", "计算方式", "取值范围", "业务含义"],
        [
            ["anomaly_ratio", "异常评论（medium/high）数 / 评论总数", "0～1", "评论中异常形态的比例"],
            ["duplicate_ratio", "参与近重复的评论数 / 评论总数", "0～1", "评论中重复/模板内容比例"],
            ["user_risk_ratio", r"$n_p^{\mathrm{risk}} / n_p^{\mathrm{user}}$（$R_u \geq 0.55$ 用户占比）", "0～1", "评论用户中高风险用户的比例"],
            ["low_rating_ratio", "1～2 星评论数 / 评论总数", "0～1", "低评分比例"],
            ["rating_variance_score", r"$\min(\sigma_p^2 / 4,\, 1)$", "0～1", "评分离散程度（口碑争议）"],
            ["burst_score", r"$\min\!\left(\mathrm{P95}(c_t / \bar{c}_{30}) / 5,\, 1\right)$", "0～1", "评论量突增程度"],
        ],
        font_size=8,
        col_align=["l", "l", "c", "l"],
    )
    r.code(
        "代码4-2　商品质量风险评分（ProductRiskJob 节选）",
        "// 1) 六维比例：异常评论 / 近重复 / 异常用户 / 低评分 / 评分方差 / 评论突增\n"
        "val withRatio = joined\n"
        "  .withColumn(\"anomaly_ratio\", $\"anomaly_cnt\" / greatest($\"review_count\", lit(1)))\n"
        "  .withColumn(\"duplicate_ratio\", $\"dup_cnt\" / greatest($\"review_count\", lit(1)))\n"
        "  .withColumn(\"user_risk_ratio\", $\"bad_user_cnt\" / greatest($\"total_user_cnt\", lit(1)))\n"
        "  .withColumn(\"rating_variance_score\", least($\"rating_variance\" / 4.0, lit(1.0)))\n"
        "  .withColumn(\"burst_score\", least($\"burst_p95\" / 5.0, lit(1.0)))\n"
        "// 2) 各维度 min-max 归一化后等权平均\n"
        "val scored = df.withColumn(\"product_risk_score\", round(\n"
        "  (n_anomaly_ratio + n_duplicate_ratio + n_user_risk_ratio +\n"
        "   n_low_rating_ratio + n_rating_variance_score + n_burst_score) / 6.0, 4))\n"
        "// 3) 分位数分级：P60=0.2354 为 medium，P85=0.3351 为 high\n"
        "val q = scored.stat.approxQuantile(\"product_risk_score\", Array(0.60, 0.85), 0.01)\n"
        "val out = scored.withColumn(\"risk_level\",\n"
        "  when($\"product_risk_score\" >= q(1), \"high\")\n"
        "   .when($\"product_risk_score\" >= q(0), \"medium\").otherwise(\"low\"))\n"
        "  .withColumn(\"risk_reason\", concat_ws(\"|\",\n"
        "    when(n_anomaly_ratio > 0.6, \"high_anomaly_ratio\"),\n"
        "    when(n_duplicate_ratio > 0.6, \"duplicate_reviews\"),\n"
        "    when(n_low_rating_ratio > 0.6, \"low_rating\"),\n"
        "    when(n_burst_score > 0.6, \"review_burst\"), ...))",
    )

    r.h3("4.3.2　风险评分与分级结果")
    r.p(
        "对 21,164 个商品计算风险分，按分位数阈值 0.2354/0.3351 分为三级，结果如表 4-7 所示：low 12,588 个（59.48%）、"
        "medium 5,222 个（24.68%）、high 3,354 个（15.85%）。全量商品的六维均值为：低评分率 21.22%、异常评论比例 12.63%、"
        "近重复比例 9.54%、异常用户比例 0.01%、评论突增分 0.435、平均评分 3.93。商品风险分主要由低评分与评论突增两个维度驱动；详见 4.3.4 节的权重敏感性讨论。"
    )
    r.table(
        "表4-7　商品风险等级分布（N = 21,164）",
        ["风险等级", "商品数", "占比", "风险分区间", "平均风险分", "阈值"],
        [
            ["low", "12,588", "59.48%", "0.0000～0.2350", "0.0867", "—"],
            ["medium", "5,222", "24.68%", "0.2354～0.3350", "0.2880", "P60 = 0.2354"],
            ["high", "3,354", "15.85%", "0.3351～0.5926", "0.3895", "P85 = 0.3351"],
            ["合计", "21,164", "100.00%", "0.0000～0.5926", "—", "—"],
        ],
        font_size=8.5,
        col_align=["c", "c", "c", "c", "c", "c"],
    )
    r.figure("4-1", "社区发现与风险评估作业运行日志截图", "GraphX Louvain 日志（selfTest=true、社区数 19,978）以及 ProductRiskJob 日志（阈值 med=0.2354 high=0.3351），可截取终端输出。")

    r.h3("4.3.3　风险原因与典型商品")
    r.p(
        "风险原因的分布（表 4-8）显示：无单一维度超过 0.6 的商品 7,825 个（36.98%），其余商品的 reason 以 review_burst（评论突增，6,587 个）为最多，"
        "其次是 review_burst|rating_volatility（2,056 个）、low_rating（1,516 个）、rating_volatility（834 个）、duplicate_reviews（685 个）、"
        "high_anomaly_ratio（495 个）。这说明风险分并非只由低评分驱动——“评论量突增 + 评分波动”是高风险商品最常见的组合。"
        "表 4-9 列出风险分最高的 5 个商品：B0000DJEIF 风险分 0.5926，同时命中 high_anomaly_ratio|low_rating|review_burst|rating_volatility；"
        "B0881G6GD3 风险分 0.5833，命中 review_burst|rating_volatility。"
        "这些商品只有少量评论（2～3 条），风险分高是因为多个比例维度被放大，因此在业务复核时应优先看“评论数 ≥ 一定阈值”的高风险商品，"
        "避免被小样本比例误导。"
    )
    r.table(
        "表4-8　商品风险原因组合分布（Top 8）",
        ["risk_reason", "商品数", "占比", "解读"],
        [
            ["（空）", "7,825", "36.98%", "无单维度超过 0.6"],
            ["review_burst", "6,587", "31.12%", "仅评论突增"],
            ["review_burst|rating_volatility", "2,056", "9.71%", "评论突增 + 评分波动"],
            ["low_rating", "1,516", "7.16%", "仅低评分率"],
            ["rating_volatility", "834", "3.94%", "仅评分方差大"],
            ["duplicate_reviews", "685", "3.24%", "仅近重复比例高"],
            ["high_anomaly_ratio", "495", "2.34%", "仅异常评论比例高"],
            ["high_anomaly_ratio|low_rating", "367", "1.73%", "异常评论 + 低评分"],
        ],
        font_size=8,
        col_align=["l", "c", "c", "l"],
    )
    r.table(
        "表4-9　风险分最高的 5 个商品",
        ["parent_asin", "商品标题（截断）", "评论数", "风险分", "风险原因"],
        [
            ["B0000DJEIF", "Toshiba Satellite P25-S509 Laptop (2.80-GHz Pent…", "3", "0.5926", "high_anomaly_ratio|low_rating|review_burst|rating_volatility"],
            ["B0881G6GD3", "2 Pack LϟK Screen Protector Compatible for iPad…", "2", "0.5833", "review_burst|rating_volatility"],
            ["B08R9G6S7Y", "AOICRIE 2pcs BMS 5S 21V 18650 Li-ion Lithium Bat…", "2", "0.5833", "review_burst|rating_volatility"],
            ["B09234HBSD", "Sony X950H 65-Inch 4K Ultra HD Smart LED TV (Ren…", "2", "0.5833", "high_anomaly_ratio|review_burst|rating_volatility"],
            ["B09TRY323G", "Brinno BCC2000 Lite Construction Bundle, TLC2020…", "2", "0.5833", "high_anomaly_ratio|review_burst|rating_volatility"],
        ],
        font_size=7.8,
        col_align=["l", "l", "c", "c", "l"],
    )

    r.h3("4.3.4　评估边界与讨论")
    r.p(
        "必须强调该风险分的性质：它是对“评论行为与评分表现”的代理评估，没有任何真实的商品故障、退货或经证实的虚假评论标签，"
        "因此不能称其“准确识别了商品质量缺陷”；“高风险”只代表该商品在评论数据上呈现出较多可疑线索，需要人工复核或结合售后数据确认。"
        "此外，六维等权与 min-max 归一化是人为设定：归一化对极端值敏感（如某个只有 2～3 条评论的商品，anomaly_ratio 可能是 1，"
        "归一化后直接拉高总分），这是表 4-9 中部分高风险商品评论数只有 2～3 条的原因。后续可做的改进包括："
        "① 对小数量的商品加贝叶斯平滑或最小评论数门槛；② 用熵权法/AHP 或基于人工标注的监督学习替代等权；"
        "③ 做权重扰动敏感性分析，报告排序稳定性；④ 结合商品类目基线做同品类对比；"
        "⑤ user_risk_ratio 均值仅 0.0001，该维度在六维等权中区分度较弱，后续可结合更充分的用户行为证据或调整维度权重。"
    )

    # ------------------------------------------------------------------ 4.5
    r.h2("4.4　商品月度趋势预测")
    r.h3("4.4.1　目标定义与样本")
    r.p(
        "预测目标为商品在自然月的评论量（monthly_review_count），不是销量、需求量或销售额——评论量只能反映“讨论热度”，"
        "与销量相关但不等价。样本筛选条件为：商品总评论数 ≥ 100、在数据覆盖的时间跨度内至少活跃 12 个月、跨度 ≥ 24 个月、"
        "有评论月占比 ≥ 0.3，最终纳入 780 个商品。对每个商品按月补齐时间序列（无评论月记 0），使用 t-1 及更早月份的特征预测 t 月评论量，"
        "按时间顺序取前 70% 为训练集、后 30% 为测试集，并为每个商品输出未来 1 个月（各自序列的下一个自然月）的预测。最终 product_trend_predictions 表包含"
        "历史测试 15,946 行与未来预测 780 行，共 16,726 行。"
    )

    r.h3("4.4.2　特征构造与防泄漏")
    r.p(
        "趋势预测使用 10 个滞后特征（表 4-10）：lag_1、lag_2、lag_3、lag_6、lag_12 为前 1/2/3/6/12 个月的评论量；"
        "rolling_mean_3/6/12 为前 3/6/12 个月（不含当月）的滚动均值；lag_growth_3 = (lag_1 − rolling_mean_3)/max(rolling_mean_3,1)，"
        "lag_growth_6 同理，用于刻画近期相对均值的增长。所有特征只使用预测月之前的数据，避免把当月目标值泄漏进特征。趋势特征构造代码如代码 4-3 所示。"
    )
    r.table(
        "表4-10　趋势预测的 10 个滞后特征",
        ["特征", "定义", "作用"],
        [
            ["lag_1 / lag_2 / lag_3", "前 1 / 2 / 3 个月评论量", "短期惯性"],
            ["lag_6 / lag_12", "前 6 / 12 个月评论量", "中期与季节性参考"],
            ["rolling_mean_3 / 6 / 12", "前 3 / 6 / 12 个月均值（不含当月）", "平滑趋势"],
            ["lag_growth_3 / lag_growth_6", "(lag_1 − rolling_mean_k)/max(rolling_mean_k,1)", "近期增长/回落幅度"],
        ],
        font_size=8.5,
        col_align=["l", "l", "l"],
    )
    r.code(
        "代码4-3　趋势特征构造（Spark Window，节选）",
        "val w = Window.partitionBy($\"parent_asin\").orderBy($\"m_idx\")\n"
        "val feat = series\n"
        "  .withColumn(\"lag_1\", lag($\"monthly_review_count\", 1).over(w))\n"
        "  .withColumn(\"lag_12\", lag($\"monthly_review_count\", 12).over(w))\n"
        "  .withColumn(\"rolling_mean_3\", avg($\"monthly_review_count\").over(w.rowsBetween(-3, -1)))\n"
        "  .withColumn(\"rolling_mean_12\", avg($\"monthly_review_count\").over(w.rowsBetween(-12, -1)))\n"
        "  .withColumn(\"lag_growth_3\",\n"
        "    (col(\"lag_1\") - col(\"rolling_mean_3\")) / greatest(col(\"rolling_mean_3\"), lit(1.0)))\n"
        "  .na.fill(0.0)\n"
        "// 按时间顺序 70/30 划分；LinearRegression(maxIter=50, regParam=0.01) 与 RandomForest(60 树, maxDepth=10, seed=42)\n"
        "val lr = new LinearRegression().setLabelCol(\"label\").setFeaturesCol(\"features\")\n"
        "  .setMaxIter(50).setRegParam(0.01).fit(train)",
    )

    r.formula(r"\mathrm{MAE} = \frac{1}{N}\sum_{i=1}^{N}|y_i - \hat{y}_i|,\quad \mathrm{RMSE} = \sqrt{\frac{1}{N}\sum_{i=1}^{N}(y_i - \hat{y}_i)^2},\quad \mathrm{WAPE} = \frac{\sum_{i=1}^{N}|y_i - \hat{y}_i|}{\sum_{i=1}^{N}|y_i|}")
    r.p("其中 $y_i$ 为真实月度评论量，$\hat{y}_i$ 为预测值，$N$ 为测试样本数。")

    r.h3("4.4.3　模型对比与结果")
    r.p(
        "在同一测试集上对比四种模型（表 4-11）：persistence（直接以上月值作为预测）、MA3（前 3 个月均值）、线性回归、随机森林。"
        "结果显示：线性回归的 RMSE 最低（2.449，MAE 1.156），优于 persistence（2.631）、随机森林（2.831）与 MA3（2.886）；"
        "但四者的 WAPE 都在 60%～62% 之间（persistence 60.00%、LR 61.90%），说明月度评论量噪声大、仅靠滞后特征难以准确预测，"
        "线性回归相对基线的提升有限。随机森林在本协议下同样未表现出优势（RMSE 2.831），"
        "已如实更新。结果也提示：不要把预测值当作销量预测，若业务需要销量预测，应引入价格、促销、广告、库存等外部变量。"
    )
    r.table(
        "表4-11　月度评论量预测误差对比（780 个商品，测试集 15,946 行）",
        ["模型", "MAE", "RMSE", "WAPE", "说明"],
        [
            ["Persistence（上月值）", "1.120", "2.631", "60.00%", "基线：直接以上月评论量作为预测"],
            ["Moving Average-3（MA3）", "1.160", "2.886", "62.15%", "基线：前 3 个月均值"],
            ["Linear Regression（LR）", "1.156", "2.449", "61.90%", "10 个滞后特征；RMSE 最低"],
            ["Random Forest（RF）", "1.160", "2.831", "62.12%", "60 棵树、maxDepth=10、seed=42"],
        ],
        font_size=8.5,
        col_align=["l", "c", "c", "c", "l"],
    )
    r.figure("4-2", "典型商品月度评论量历史预测与未来预测曲线", "选 1～2 个商品绘制：实际值折线 + persistence/MA3/LR/RF 预测曲线 + 未来 1 个月预测点（数据来自 product_trend_predictions 表，含 prediction_type=historical_test / future_forecast）。")

    r.h3("4.4.4　特征重要性与结果解释")
    r.p(
        "两个模型的特征重要性/系数如表 4-12 所示。线性回归中绝对值最大的系数是 lag_growth_6（-0.9599）、lag_1（+0.7241）、"
        "lag_growth_3（-0.3627）、rolling_mean_3（+0.2036）；随机森林中重要性最高的是 lag_1（0.2936）、rolling_mean_3（0.2270）、"
        "lag_2（0.1121）、rolling_mean_6（0.1062）。两种模型都把最近一个月水平和近 3 个月均值作为核心信号；"
        "增长率为负系数（近期高于均值时预测回落）说明序列存在均值回归倾向——评论量不会持续高速增长，这与业务常识一致。"
        "另外，部分特征（如 lag_12）重要性很低，可能因为多数商品历史不足 12 个月或季节效应弱。"
    )
    r.table(
        "表4-12　趋势模型特征系数与重要性（Top 6）",
        ["排名", "线性回归特征", "系数", "随机森林特征", "重要性"],
        [
            ["1", "lag_growth_6", "-0.9599", "lag_1", "0.2936"],
            ["2", "lag_1", "0.7241", "rolling_mean_3", "0.2270"],
            ["3", "lag_growth_3", "-0.3627", "lag_2", "0.1121"],
            ["4", "rolling_mean_3", "0.2036", "rolling_mean_6", "0.1062"],
            ["5", "rolling_mean_6", "0.1675", "lag_3", "0.0772"],
            ["6", "lag_3", "-0.1182", "lag_growth_6", "0.0534"],
        ],
        font_size=8.5,
        col_align=["c", "l", "c", "l", "c"],
    )
    r.p(
        "预测结果的使用边界：① 目标只是月度评论量，不是销量；② 数据跨度为 1999～2023 年，期间平台生态、商品生命周期变化大，"
        "模型学到的是平均的短期惯性，不适合做新品或突发热点的长期预测；③ WAPE 60% 说明误差仍然较大，业务上应把预测值作为"
        "“趋势参考区间”而非精确值；④ 若引入促销日历、节假日、广告投放、商品价格等特征，预测效果可能提升，这也是后续工作方向。"
    )
