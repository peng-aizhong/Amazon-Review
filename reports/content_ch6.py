# -*- coding: utf-8 -*-
"""第6章 RAG 智能问答系统"""


def write(r):
    r.h1("6　RAG 智能问答系统设计与实现")
    r.p(
        "本章介绍系统的特色模块——面向电商评论的 RAG（Retrieval-Augmented Generation，检索增强生成）智能问答系统。"
        "系统把商品知识、评论证据和分析结果统一组织为三个 Lucene 知识库，支持中文自然语言提问、商品名搜索点选与多轮指代，"
        "返回带证据编号、原文与商品图片的回答。本章依次说明总体流程、知识库构建、查询理解、混合检索与重排、回答生成、"
        "检索质量评估与系统接口，所有规模与评测数字均来自 data/rag_index 索引与 experiments/rag_eval 评测结果。"
    )

    # ------------------------------------------------------------------ 6.1
    r.h2("6.1　系统目标与总体设计")
    r.h3("6.1.1　设计目标与约束")
    r.p(
        "设计目标包括：① 用户不需要记商品编号（ASIN），可以用商品名点选或直接用自然语言提问；② 回答必须“有据可查”——"
        "每条结论都能对应到具体的商品/评论/分析证据，并给出证据编号；③ 在没有配置大模型 API Key 的情况下也能工作，"
        "且不编造内容；④ 与现有 Spring Boot 服务同进程部署，不引入需要额外运维的向量数据库。"
    )
    r.p(
        "约束条件：项目运行环境无法从 Docker Hub 拉取 Qdrant 镜像，且需要在 8 核 CPU、16 GB 内存的单机上完成 50 万级评论的"
        "索引与查询；评论文本为英文，而业务提问为中文；评论属于用户生成内容，不能把评论原文当作指令执行。"
        "针对这些约束，系统选择 Lucene 9 原生 BM25 + HNSW 向量检索在同一 JVM 内完成混合检索；向量模型采用 "
        "bge-small-en-v1.5 的 ONNX int8 量化版本（32 MB，384 维），CPU 可承受；针对中文提问维护中英文查询规范化词表；"
        "在回答生成阶段用固定提示词约束大模型“只依据证据回答、不得编造、评论观点不等同事实、必须给出证据编号”。"
    )

    r.h3("6.1.2　处理流程")
    r.p(
        "RAG 问答的完整链路为：接收用户问题，结合会话上下文与商品定位（可选）完成意图识别，"
        "对查询做中英规范化后执行三路混合检索（products、reviews、analysis），"
        "经意图路由与证据选取生成回答（LLM 或抽取式），最后返回回答、"
        "证据列表与商品卡（含图片）。各环节的输入输出与实现类如表 6-1 所示，处理流程如图 6-1 所示。"
    )
    r.table(
        "表6-1　RAG 问答处理流程与实现",
        ["阶段", "输入", "处理", "输出", "实现"],
        [
            ["上下文定位", "问题、session_id、context_asin", "提取 ASIN / 沿用会话商品 / 商品名搜索点选", "目标商品（可空）", "RagService.sessionContext"],
            ["意图识别", "问题文本", "正则/关键词匹配，识别 5 类意图与是否聚焦低分", "intent（kind、asins、keywords、lowRatingOnly）", "RagService.parseIntent"],
            ["查询规范化", "问题关键词", "QueryNormalizer 中英词表映射、定位词与属性词分离", "英文检索词", "QueryNormalizer"],
            ["向量化", "规范化检索词", "BertTokenizer（WordPiece，maxLen=128）生成 ONNX 句向量", "384 维查询向量", "EmbeddingService"],
            ["混合检索", "检索词、查询向量、商品过滤", "BM25 + KNN + RRF（可选 Reranker）", "Top-K 文档", "HybridRetriever"],
            ["证据组织", "检索结果", "按意图选取商品卡、评论证据（Top8）与分析摘要；附 [证据N] 编号", "answer + evidence + products", "RagService"],
            ["回答生成", "证据、问题", "LLM 生成或抽取式拼接", "回答文本", "RagService.generateAnswer"],
        ],
        font_size=8,
        col_align=["l", "l", "l", "l", "l"],
    )
    r.figure("6-1", "RAG 智能问答系统处理流程图", "绘制用户问题、意图识别与商品定位、查询规范化、BM25 与 HNSW 两路检索、RRF 融合（可选重排）、证据组织、抽取式或 LLM 回答、前端展示（含证据编号与商品卡）各环节。")

    # ------------------------------------------------------------------ 6.2
    r.h2("6.2　知识库构建")
    r.h3("6.2.1　三类知识文档")
    r.p(
        "RAG 知识库由三类文档构成，均使用 Lucene 9 IndexWriter 写入独立目录（data/rag_index/products、reviews、analysis），"
        "文档 id 分别为 prod:<parent_asin>、rev:<review_id>、analysis:<id>，保留统一公共字段 id / doc_type / asin / text，"
        "并存储标题、正文、评分、日期、有用票、验证购买等字段供前端展示。知识库规模如表 6-2 所示。"
    )
    r.table(
        "表6-2　RAG 三类知识库规模（data/rag_index）",
        ["索引目录", "文档单元", "文档数", "主要字段", "说明"],
        [
            ["products", "一个商品一篇文档", "21,164", "title、main_category、average_rating、rating_number、price、store、text（特点/描述/类目）", "商品知识问答与商品卡定位"],
            ["reviews", "一条评论一篇文档", "499,972", "review_id、rating、title、text、review_date、helpful_vote、verified_purchase、rating_i、vec", "评论证据检索；BM25 覆盖全部，语义向量覆盖 122,119 篇"],
            ["analysis", "一个商品的风险/趋势等分析结论", "21,165", "text（风险等级、风险分、原因、预测摘要等）", "商品质量风险分析类问题"],
        ],
        font_size=8,
        col_align=["l", "l", "c", "l", "l"],
    )
    r.p(
        "说明：reviews 索引（499,972 篇）构建于清洗前的 500,000 条快照；其后的文本规范化去重将主数据变为 494,476 条，"
        "两者 review_id 体系一致（同一假设计算规则），但文档集合略有差异。索引重建带断点续建能力，可在需要时按最新数据重跑"
        "（约 2～3 小时），这一点已在 7.4.4 节局限中说明。"
    )

    r.h3("6.2.2　文档构造与选择性向量化")
    r.p(
        "商品文档的 text 由标题、类目、平均评分、评分数量、价格、店铺、特点（最多 8 条）与描述（最多 3 段）拼接而成，"
        "向量计算时截取前 800 个字符；评论文档的 text 由“评分、评论标题、评论正文、评论日期、有用票数、是否验证购买”拼接，"
        "向量计算时只取前 500 个字符（长评论尾部对语义贡献较小，同时降低 CPU padding 开销）。"
        "为了在 CPU 环境下将 50 万条评论的索引时间控制在可接受范围，项目采用“全量 BM25 + 选择性语义向量”的策略："
        "全部评论进入 BM25 全文索引；只有满足条件的高价值证据才生成语义向量——helpful_vote ≥ 3，或 rating ≤ 2 且文本长度 ≥ 150，"
        "或文本长度 ≥ 400。统计结果如表 6-3 所示：499,972 篇评论文档中有 122,119 篇生成了 384 维向量，覆盖率 24.43%。"
        "该设计在 README、/api/rag/status 的 review_vector_coverage 字段中如实披露；未覆盖的评论仍可被 BM25 关键词检索命中。"
    )
    r.table(
        "表6-3　评论知识库向量覆盖率",
        ["指标", "数值", "计算口径/说明"],
        [
            ["评论文档总数", "499,972", "reviews 索引中文档数（text 非空）"],
            ["生成语义向量的文档数", "122,119", "满足 helpful_vote≥3 或 rating≤2 且 len≥150 或 len≥400"],
            ["向量覆盖率", "24.43%", "122,119 / 499,972"],
            ["嵌入模型", "bge-small-en-v1.5（ONNX int8）", "384 维；模型文件 model_int8.onnx，约 32 MB"],
            ["索引大小", "约 533 MB", "products 约 167 MB、reviews 约 365 MB、analysis 约 1 MB"],
        ],
        font_size=8.5,
        col_align=["l", "c", "l"],
    )
    r.code(
        "代码6-1　知识库文档构造与选择性向量化（RagCorpusBuilder 节选）",
        "// 评论文档：一个 review_id 一个文档，公共字段 text 同时参与 BM25 与存储\n"
        "private def shouldVectorize(r: Row): Boolean = {\n"
        "  val hv = scala.util.Try(str(r, \"helpful_vote\").toInt).getOrElse(0)\n"
        "  val rating = scala.util.Try(str(r, \"rating\").toDouble).getOrElse(0.0)\n"
        "  val len = str(r, \"text\").length\n"
        "  hv >= 3 || (rating <= 2.0 && len >= 150) || len >= 400\n"
        "}\n"
        "private def reviewDoc(r: Row, vec: Option[Array[Float]]): Document = {\n"
        "  val doc = new Document()\n"
        "  doc.add(new StringField(\"id\", s\"rev:${str(r, \"review_id\")}\", Field.Store.YES))\n"
        "  doc.add(new StringField(\"doc_type\", \"review\", Field.Store.YES))\n"
        "  doc.add(new StringField(\"asin\", str(r, \"parent_asin\"), Field.Store.YES))\n"
        "  doc.add(new TextField(\"text\", reviewText(r), Field.Store.YES))\n"
        "  doc.add(new StoredField(\"title\", str(r, \"title\")))\n"
        "  doc.add(new StoredField(\"rating\", str(r, \"rating\")))\n"
        "  doc.add(new IntPoint(\"rating_i\", math.round(rating).toInt))\n"
        "  vec.foreach(v => doc.add(new KnnFloatVectorField(\"vec\", v, VectorSimilarityFunction.COSINE)))\n"
        "  doc\n"
        "}",
    )

    r.h3("6.2.3　索引构建与断点续建")
    r.p(
        "索引构建是一个可断点续建的长任务：构建器在索引目录写入 DONE 标记文件与 metrics.json，作业启动时若发现已有部分索引，"
        "则通过读取已有索引中的 review_id 集合跳过已写入文档，从断点继续；每 5,000 条 commit 一次，既保证构建过程中可增量检索，"
        "又避免段数量过多。向量化时使用 int8 量化模型、按文本长度排序分桶批推理、4 线程并行批次，将 50 万评论的索引时间控制在"
        "数小时量级。实测过程中 JVM 曾两次被运行环境终止，均通过断点续建补齐，最终 reviews 索引写入 499,972 篇文档并落盘 DONE。"
    )

    # ------------------------------------------------------------------ 6.3
    r.h2("6.3　查询理解与商品定位")
    r.h3("6.3.1　意图识别")
    r.p(
        "parseIntent 根据问题中的 ASIN 正则（\\bB0[A-Z0-9]{8}\\b）、关键词与否定含义，识别 5 类意图，并判断是否聚焦低分/负面评论。"
        "意图集合与路由策略如表 6-4 所示。意图决定后续检索的证据权重：例如 product_qa 侧重商品文档 + 评论；risk 强制检索低分评论"
        "（rating ≤ 2 过滤）并附带分析结果；compare 要求解析两个 ASIN；recommend 侧重正向证据与商品卡。"
    )
    r.table(
        "表6-4　RAG 意图识别规则",
        ["意图", "触发条件（示例）", "证据路由", "说明"],
        [
            ["product_qa", "未命中其他意图（如“这款商品怎么样”）", "商品 3 篇 + 评论 TopK + 分析 2～3 篇", "默认意图，商品知识问答"],
            ["review_evidence", "含“评价/评论/review/怎么说”", "商品 + 评论证据优先", "评论证据问答"],
            ["risk", "含“问题/缺点/差评/质量/风险/异常/低分/不足”", "强制低分评论过滤 + 分析结果", "商品质量风险与问题分析"],
            ["compare", "两个 ASIN 或含“对比/比较/compare/vs”", "分别检索两个商品与评论", "双商品对比"],
            ["recommend", "含“推荐/值得/买/recommend/worth”", "商品 + 正向评论", "推荐理由解释"],
        ],
        font_size=8,
        col_align=["l", "l", "l", "l"],
    )

    r.h3("6.3.2　中英文查询规范化")
    r.p(
        "由于语料为英文、问题为中文，直接使用中文词项在 Lucene 标准分析器中无法命中。QueryNormalizer 维护了一个领域词表，"
        "将中文品类、属性、问题类型词映射为英文检索词，并区分“定位词”（品类/品牌，用于商品定位）与“属性词”（续航/音质/质量等，"
        "只参与内容检索、不用于定位商品，避免“质量问题”定位到标题含 Quality 的无关商品）。部分映射如表 6-5 所示。"
        "规范化后的文本用于 BM25 与向量化；原问题仍保留用于意图识别与回答。"
    )
    r.table(
        "表6-5　QueryNormalizer 中英文映射示例",
        ["中文查询词", "英文检索词", "类型", "示例问题"],
        [
            ["续航", "battery life", "属性", "这款商品的续航怎么样"],
            ["音质", "sound quality", "属性", "蓝牙耳机的音质好不好"],
            ["降噪", "noise cancelling", "属性", "降噪效果怎么样"],
            ["质量/问题", "quality / problem", "属性（低分触发）", "这款商品有哪些主要问题"],
            ["蓝牙耳机", "bluetooth earbuds / headphones", "品类（定位词）", "蓝牙耳机推荐哪款"],
            ["收音机", "radio", "品类（定位词）", "Midland 天气收音机怎么样"],
            ["充电器", "charger", "品类（定位词）", "Anker 充电器怎么样"],
            ["对比", "compare", "意图词", "A 和 B 哪个好"],
        ],
        font_size=8.5,
        col_align=["l", "l", "c", "l"],
    )
    r.p(
        "词表覆盖 40 多个品类词与常见属性词（耳机、音箱、收音机、充电器、数据线、键盘、鼠标、投影仪、摄像头、麦克风、显示器、"
        "支架、电池、线缆等），但仍是人工维护的词典，无法覆盖所有自然语言表达；这是第 6.6.4 节评测中中文属性查询偏弱的原因之一，"
        "改进方向包括扩充同义词、引入翻译模型或使用中英双语向量模型。"
    )

    r.h3("6.3.3　商品定位与多轮会话")
    r.p(
        "为了做到“不用记 ASIN”，系统按以下优先级确定目标商品：问题中的 ASIN（最高）、页面点选的商品（context_asin）、"
        "品类或品牌词对全量 21,164 个商品标题的打分定位结果、会话上文中记住的商品（session_id）。当问题含“这款/该商品/这个”等指代词"
        "且上述方式都定位失败时，系统明确提示用户提供 ASIN 或商品名，而不是随机抓取一个商品。商品定位测试中，品牌 + 品类词"
        "（如“Blink 的相机怎么样”“Audio-Technica 的耳机怎么样”“Midland 的收音机怎么样”）均能定位到对应品牌的商品，商品卡命中率 0.963。"
        "定位与多轮会话规则如表 6-6 所示。"
    )
    r.table(
        "表6-6　商品定位优先级与多轮会话规则",
        ["优先级", "来源", "处理方式", "失败时的行为"],
        [
            ["1", "问题中的 ASIN", "正则提取 B0 开头 10 位编号（最多 2 个）", "继续下一级"],
            ["2", "页面点选的商品", "请求体 context_asin 直接指定", "继续下一级"],
            ["3", "品类/品牌词", "对 21,164 个商品标题做多词命中打分（命中数 + 标题前缀品牌加分）", "继续下一级"],
            ["4", "会话上文", "session_id 映射到上次成功定位的商品，支持“它/这款”指代", "若含指代词则提示提供商品；否则全局检索"],
        ],
        font_size=8.5,
        col_align=["c", "l", "l", "l"],
    )

    # ------------------------------------------------------------------ 6.4
    r.h2("6.4　混合检索与重排")
    r.h3("6.4.1　BM25 全文检索")
    r.p(
        "BM25 路使用 Lucene 的 BooleanQuery：先把规范化后的查询切分为长度 > 1 的 ASCII 词项（最多 24 个，去重），"
        "对 text 字段构造 SHOULD 子句并加权 2.0，要求整组 MUST 命中；若指定 ASIN 则追加 asin 字段的 FILTER，"
        "若聚焦低分评论则追加 rating_i 的 IntPoint 范围过滤 [1,2]。Lucene 默认的 BM25 相似度为 k1=1.2、b=0.75，"
        "对短文本较多的评论字段做了长度归一化。BM25 路返回 topK×4 个候选及原始分数。"
        "为避免中文虚词在英文索引中永远无法命中却占用词位，过滤逻辑只保留 ASCII 字母/数字词项。"
    )

    r.formula(r"\mathrm{BM25}(q,d)=\sum_{t\in q}\mathrm{IDF}(t)\cdot\frac{f(t,d)(k_1+1)}{f(t,d)+k_1\left(1-b+b\frac{|d|}{\mathrm{avgdl}}\right)}")
    r.p("其中 $f(t,d)$ 为词项 $t$ 在文档 $d$ 中的词频，$|d|$ 为文档长度，$\mathrm{avgdl}$ 为平均文档长度，Lucene 默认取 $k_1=1.2$、$b=0.75$。")

    r.h3("6.4.2　HNSW 向量检索与过滤下推")
    r.p(
        "向量路把 384 维查询向量传入 KnnFloatVectorQuery（HNSW，余弦相似度），返回分数最高的 k = max(topK×8, 40) 条结果。"
        "如果存在 ASIN 或低分过滤条件，系统把过滤条件构造为 BooleanQuery（TermQuery(asin) 与 IntPoint 范围查询）作为 "
        "KnnFloatVectorQuery 的 filter 参数下推到 Lucene 检索阶段，而不是先取 topK 再在代码里过滤。"
        "这样可以避免“某商品评论较少、先检索 topK 再过滤导致证据为空”的问题。向量相似度采用余弦距离，"
        "文档向量与查询向量都做 L2 归一化，内积等价于余弦相似度。"
    )

    r.h3("6.4.3　RRF 融合")
    r.p(
        "两路检索的结果通过倒数排名融合（Reciprocal Rank Fusion，RRF）合并："
    )
    r.formula(r"R_{\mathrm{RRF}}(d)=\sum_{r\in\{\mathrm{BM25},\mathrm{KNN}\}}\frac{1}{k+\mathrm{rank}_r(d)}")
    r.p(
        "其中 $k=60$（经验取值），$\mathrm{rank}_r(d)$ 从 0 开始。RRF 只使用排名而不使用原始分数，避免 BM25 分数与向量相似度量纲不一致的问题。"
        "系统支持四种检索模式：bm25（仅关键词）、vec（仅向量）、rrf（BM25 + 向量，默认）、rrf_rerank（在 RRF 候选池上再用交叉编码器重排）。"
        "此外，当带 ASIN 过滤且关键词检索为空时，系统提供“ASIN 精确回退”：直接返回该商品的评论（按有用票/评分排序），"
        "保证不会因为关键词不命中而丢失商品证据。检索模式与参数如表 6-7 所示。"
    )
    r.table(
        "表6-7　检索模式与关键参数",
        ["模式", "检索路", "候选/输出", "参数", "说明"],
        [
            ["bm25", "BM25 仅关键词", "先取 topK×4 候选再截取 topK", "词项最多 24；text 加权 2.0", "可解释、精确匹配强"],
            ["vec", "HNSW 仅向量", "先取 topK×8（最少 40）候选再截取 topK", "余弦相似度；过滤条件下推", "语义匹配、同义改写友好"],
            ["rrf（默认）", "BM25 + HNSW", "两路结果取并集后做 RRF 融合并截取 topK", "RRF k=60", "关键词与语义互补"],
            ["rrf_rerank", "RRF + 交叉编码器", "在 RRF 候选池 max(topK×3,24) 上重排后截取 topK", "ms-marco-MiniLM-L-6-v2（ONNX int8），query+doc 截断 600 字符", "验证重排是否带来增益"],
        ],
        font_size=8,
        col_align=["l", "l", "l", "l", "l"],
    )
    r.code(
        "代码6-2　混合检索与 RRF/重排核心（HybridRetriever 节选）",
        "// BM25：ASCII 有效词项（中文虚词不占词位），text 加权 2.0，整组 MUST\n"
        "val terms = clean.split(\"\\\\s+\").filter(t => t.length > 1 && t.forall(c => c < 128 && c.isLetterOrDigit))\n"
        "  .map(_.toLowerCase).distinct.take(24)\n"
        "// 向量：过滤条件下推（asin TermQuery + rating_i 范围），避免先检索再过滤\n"
        "val k = math.max(topK * 8, 40)\n"
        "val filterQ = if (filterClauses.isEmpty) null else ...\n"
        "val knnQ = new KnnFloatVectorQuery(\"vec\", queryVec, k, filterQ)\n"
        "// RRF：score = sum 1/(60 + rank)，只用排名规避 BM25 与余弦的分数量纲差异\n"
        "val rrfK = 60.0\n"
        "val s = 1.0 / (rrfK + bm25Rank(id) + 1) + 1.0 / (rrfK + vecRank(id) + 1)\n"
        "// 可选重排：交叉编码器对 (query, doc) 逐对打分后取 topK\n"
        "if (mode == \"rrf_rerank\") {\n"
        "  val scores = Reranker.scoreBatch(queryText, hits.map(h => s\"${h.title} ${h.body}\".take(600)))\n"
        "  hits.zip(scores).sortBy(-_._2).take(topK).map(_._1)\n"
        "}",
    )

    r.h3("6.4.4　交叉编码器重排与负结果")
    r.p(
        "为验证“RRF 之后再重排”的增益，项目引入交叉编码器 ms-marco-MiniLM-L-6-v2（ONNX int8），把查询与文档拼接为句对"
        "（[CLS] query [SEP] doc [SEP]）输入 BERT 编码器得到相关性 logit，对 RRF 候选池逐对打分后重新排序。"
        "实验结果显示重排并未提升指标（Hit@8 从 0.5926 降至 0.5556，MRR 从 0.4204 降至 0.4078），可能原因是："
        "① 该重排模型在通用英文段落检索数据（MS MARCO）上训练，与“中文问题 + 英文评论片段”的领域不匹配；"
        "② 评论文本短且噪声大，交叉编码器难以判断相关性；③ 候选池只有 24 条，RRF 已把相关证据排得较好。"
        "因此系统默认关闭重排（默认 mode=rrf），但保留 rrf_rerank 模式供对比与后续扩展。"
    )

    # ------------------------------------------------------------------ 6.5
    r.h2("6.5　回答生成与证据引用")
    r.h3("6.5.1　证据组织")
    r.p(
        "检索完成后，RagService 按意图组织证据：商品证据（最多 3 篇，转成商品卡，含 parent_asin、标题、平均评分、评分数量、价格、"
        "店铺、类目、主图 URL）、评论证据（TopK 条，每条含 review_id、评分、日期、有用票、是否验证购买、标题/正文原文）、"
        "分析证据（最多 3 篇，商品风险等级、风险分、风险原因、趋势预测摘要等）。去重后按证据顺序编号 [证据1]、[证据2]…，"
        "回答中的每条引用都对应到此编号。商品卡查询通过 LocalCatalog 注册的 product_images 表取出主图（is_primary=true 的 "
        "image_url），前端图片加载失败时显示“暂无图片”占位，不影响文字证据。"
    )

    r.h3("6.5.2　抽取式回答（默认，无 LLM 时）")
    r.p(
        "当环境变量 LLM_API_KEY 为空时（默认），系统使用抽取式回答：不调用任何外部模型，直接根据意图与证据拼接回答，"
        "例如“商品信息：…；评论证据（共 8 条）：负面反馈：[证据3] 2 星（2018-06-12）：…”。这种回答没有生成模型的改写，"
        "但每条内容都来自证据原文，引用准确率与忠实度为 1.0（评测结果见 6.6 节），适合课堂演示与无网络环境。"
        "回答末尾会说明“评论为个别用户观点，不代表商品整体质量；风险分级为相对指标”等免责声明；当检索不到证据或"
        "商品未定位时，明确说明原因并给出下一步建议（如“请提供 ASIN 或商品名”）。"
    )
    r.code(
        "代码6-3　RAG 问答接口调用示例",
        "POST /api/rag/ask\n"
        "{\"question\": \"B00176T9OY 这款商品有哪些主要问题？\", \"topK\": 8,\n"
        " \"session_id\": \"demo-1\", \"context_asin\": \"\", \"retrieval_mode\": \"rrf\"}\n"
        "\n"
        "响应 data（节选）：\n"
        "{\"intent\": \"risk\", \"mode\": \"extractive_fallback\", \"retrieval\": \"rrf\",\n"
        " \"embedded_model\": \"bge-small-en-v1.5(onnx-int8)\",\n"
        " \"answer\": \"商品信息：…  评论证据（共 8 条）：负面反馈：[证据3] 2 星（2018-06-12）：…\",\n"
        " \"evidence\": [{\"id\": \"rev:<review_id>\", \"doc_type\": \"review\", \"asin\": \"B00176T9OY\",\n"
        "               \"rating\": \"2.0\", \"review_date\": \"2018-06-12\", \"body\": \"…\"}],\n"
        " \"products\": [{\"asin\": \"B00176T9OY\", \"average_rating\": \"4.6\", \"images\": [{\"image_url\": \"https://…\"}]}]}\n"
        "\n"
        "其他接口：GET /api/rag/status（索引计数、模型、向量覆盖率）\n"
        "          GET /api/rag/products/search?q=weather%20radio（商品名候选）\n"
        "          POST /api/rag/build（重建知识库，与 /api/jobs/run?job=rag_build 等价）",
    )

    r.h3("6.5.3　大模型接入与约束")
    r.p(
        "配置 LLM_API_KEY 后，RagService 会将问题、意图与检索到的证据（带编号）组装为提示词，调用 OpenAI 兼容接口"
        "（默认 LLM_API_BASE=https://api.deepseek.com/v1，LLM_MODEL=deepseek-chat，超时 60 秒）生成回答。提示词包含硬约束："
        "只根据提供的证据回答事实性问题；不得编造商品属性、评论和风险分数；若证据不足则明确说明；评论观点只是个体观点，"
        "不能当作客观事实；引用证据时给出源码编号。API Key 只通过环境变量注入，不入库、不写入前端，代码仓库不含真实密钥。"
        "由于默认用抽取式回答，系统在两种模式下都可运行；如果接口超时或失败，会自动回退到抽取式回答，保证服务可用。"
    )

    # ------------------------------------------------------------------ 6.6
    r.h2("6.6　检索质量评估")
    r.h3("6.6.1　评测集构建")
    r.p(
        "为量化检索效果，scripts/rag_eval.py 从真实数据构建了 27 条查询、6 个类别的规则弱标注测试集（eval_set.jsonl）："
        "ASIN 精确查询 10 条、中文属性查询 6 条、品牌+品类定位 3 条、双商品对比 2 条、多轮指代 4 条、推荐解释 2 条。"
        "每条查询的 gold 证据由规则生成——按该商品的 helpful_vote 最高的评论（最多 8 条）、低分评论（rating ≤ 2 且 helpful 前 8）"
        "或属性关键词匹配的评论（最多 8 条），并记录期望 ASIN。需要强调，这是规则弱标注而非人工逐条标注，"
        "适合做检索策略的相对比较，不能视为绝对检索质量的最终结论。测试集类别与示例如表 6-8。"
    )
    r.table(
        "表6-8　RAG 评测集类别分布（27 条）",
        ["类别", "条数", "查询示例", "gold 规则"],
        [
            ["asin_exact", "10", "B08RD8K7ZG 这款商品有哪些主要问题？", "该 ASIN 的 helpful 前 8 条 / 低分前 8 条"],
            ["attr_cn", "6", "用户对这款商品的续航评价怎么样？", "低分或关键词匹配评论前 8"],
            ["brand_cn", "3", "Blink 的相机怎么样？", "期望 ASIN 的 helpful 前 8"],
            ["compare", "2", "B00176T9OY 和 B000SMRHWY 哪个更好？", "两商品 helpful 前 4 合并（共 8）"],
            ["multi_turn", "4", "它的用户评价怎么样？（带上下文 ASIN）", "期望 ASIN 的 helpful 前 8"],
            ["recommend", "2", "为什么推荐 B00176T9OY 这款商品？", "期望 ASIN 的 helpful 前 8"],
        ],
        font_size=8,
        col_align=["l", "c", "l", "l"],
    )

    r.h3("6.6.2　评价指标定义")
    r.p(
        "评测指标分为检索质量、商品定位与回答忠实度三类，定义如表 6-9 所示。由于 gold 集合大小不超过 8、topK=8，"
        "Recall@8 的理论上限为 1，Precision@8 的上限为 1；Hit@8 衡量是否至少命中 1 条 gold（反映“是否找到相关证据”）；"
        "MRR 衡量第一条命中证据的排名（越靠前越高）；NDCG@8 使用二值相关性（命中为 1）折损计算排序质量。"
        "此外记录 same_asin_ratio（返回商品与期望 ASIN 一致的比例）、product_hit（商品卡是否命中）、citation_accuracy"
        "（回答中引用的证据编号是否存在且对应原文）、faithfulness_extractive（抽取式回答是否逐句来自证据）和平均延迟。"
    )
    r.table(
        "表6-9　RAG 评价指标定义",
        ["指标", "计算方式", "作用"],
        [
            ["Hit@K", "topK 中至少命中 1 条 gold 的查询占比", "是否检索到证据"],
            ["Recall@K", "|topK ∩ gold| / |gold|", "覆盖了多少 gold 证据"],
            ["Precision@K", "|topK ∩ gold| / K", "返回结果中相关证据占比"],
            ["MRR", "mean(1 / 第一条命中证据的排名)", "正确证据是否排在前面"],
            ["NDCG@K", "DCG@K / IDCG@K（二值相关性）", "整体排序质量"],
            ["same_asin_ratio", "返回证据与期望 ASIN 相同的比例", "商品定位是否正确"],
            ["product_hit", "返回商品卡与期望 ASIN 一致的查询占比", "商品卡准确性"],
            ["citation_accuracy", "回答引用的 [证据N] 均存在且对应原文的比例", "引用是否可核验"],
            ["faithfulness_extractive", "抽取式回答中的事实句全部来自证据的比例", "是否编造"],
            ["latency", "单次 /api/rag/ask 端到端耗时（秒）", "响应性能"],
        ],
        font_size=8,
        col_align=["l", "l", "l"],
    )

    r.h3("6.6.3　四种检索模式结果对比")
    r.p(
        "对 bm25、vec、rrf、rrf_rerank 四种模式在 27 条查询上重复评测，总体结果如表 6-10 所示。具体来看："
        "① 向量模式（vec）的 Hit@8 最高（0.6296）、Precision@8 最高（0.2269），说明语义检索在“词不匹配但意思相关”的评论上更有优势，"
        "但 MRR 最低（0.3368），即命中往往排在后面；② BM25 与 RRF 的 Hit@8、MRR 完全相同（0.5926 / 0.4204），"
        "原因是 RRF 在 k=60 时若两路 Top-1 不同，分数会并列在 1/61，融合没有产生区分度，这一点需要后续优化 k 或加权策略；"
        "③ rrf_rerank 的 Hit@8 降至 0.5556、MRR 降至 0.4078，交叉编码器重排未带来增益（负结果已如实记录）；"
        "④ 四种模式的引用准确率、抽取式忠实度、上下文命中均为 1.0，商品卡命中率 0.963、同一 ASIN 比例 0.9352，平均延迟 1.35～2.14 秒。"
    )
    r.table(
        "表6-10　四种检索模式总体对比（27 条查询，topK=8）",
        ["指标", "bm25", "vec", "rrf（默认）", "rrf_rerank"],
        [
            ["Hit@8", "0.5926", "0.6296", "0.5926", "0.5556"],
            ["Recall@8", "0.2723", "0.2731", "0.2723", "0.2676"],
            ["Precision@8", "0.2037", "0.2269", "0.2037", "0.1991"],
            ["MRR", "0.4204", "0.3368", "0.4204", "0.4078"],
            ["NDCG@8", "0.2897", "0.2660", "0.2897", "0.2894"],
            ["same_asin_ratio", "0.9352", "0.9352", "0.9352", "0.9352"],
            ["product_hit", "0.9630", "0.9630", "0.9630", "0.9630"],
            ["citation_accuracy", "1.0", "1.0", "1.0", "1.0"],
            ["faithfulness_extractive", "1.0", "1.0", "1.0", "1.0"],
            ["平均延迟（秒）", "1.35", "2.14", "1.61", "1.56"],
        ],
        font_size=8.5,
        col_align=["l", "c", "c", "c", "c"],
    )

    r.h3("6.6.4　分类别结果与失败分析")
    r.p(
        "按查询类别拆分 Hit@8 与 MRR（取 rrf 模式），结果如表 6-11 所示。ASIN 精确类表现最好（Hit@8=0.90、MRR=0.825），"
        "因为这 10 条查询直接带 ASIN，系统用 ASIN 过滤 + 低分评论检索，证据基本命中；推荐解释类 Hit@8=1.0（只问为什么推荐，"
        "检索到的正向评论即相关）；多轮指代类 Hit@8=0.75，说明会话上下文在带 context_asin 时有效，但无上下文时仍会失手。"
        "中文属性类（attr_cn）与对比类（compare）Hit@8 偏低（0.333 与 0），品牌品类类（brand_cn）为 0。"
    )
    r.table(
        "表6-11　分类别检索结果（rrf 模式）",
        ["类别", "查询数", "Hit@8", "MRR", "主要问题"],
        [
            ["asin_exact", "10", "0.90", "0.825", "1 条因低分评论过少，gold 与返回不完全一致"],
            ["attr_cn", "6", "0.333", "0.333", "中文属性词表覆盖有限，BM25 关键词失配"],
            ["brand_cn", "3", "0.0", "0.0", "定位到同品牌同类目另一型号，gold 绑定到期望 ASIN 的评论"],
            ["compare", "2", "0.0", "0.0", "双商品对比 evidence 组织与 gold 合并规则未对齐"],
            ["multi_turn", "4", "0.75", "0.109", "无上下文时无法确定“它”指代；命中时排名偏后"],
            ["recommend", "2", "1.0", "0.333", "能命中但排序靠后（MRR 低）"],
        ],
        font_size=8.5,
        col_align=["l", "c", "c", "c", "l"],
    )
    r.p(
        "对失败案例的进一步排查表明：① 品牌品类的 3 条查询中，系统已能根据品牌 + 品类定位到同品牌商品（如 Blink 相机、"
        "Audio-Technica 耳机、Midland 收音机），但测试集 gold 绑定的是某一特定 ASIN 的评论；若系统定位到同品牌另一型号，"
        "检索到的评论虽然相关却不属于 gold 集合，导致评分为 0——这既暴露了“同品牌多型号歧义”，也说明弱标注评测集对商品定位的"
        "评价过于严格；② 对比类查询需要同时保留两个商品的证据，当前证据去重与排序把其中一方挤出 topK，导致 gold 合并集合覆盖不足；"
        "③ 中文属性的词表是人工维护的，像“续航”“音质”可以映射，但“用起来顺不顺手”“值不值”等口语表达无法覆盖。"
        "改进方向：评测集补充“定位正确但型号不同”的容错标注、对比意图单独构建证据池、引入中文问题翻译或中英双语向量模型。"
    )

    # ------------------------------------------------------------------ 6.7
    r.h2("6.7　系统接口与运行状态")
    r.p(
        "RAG 模块对外提供四个接口：POST /api/rag/ask（问答）、GET /api/rag/status（索引状态与模型信息）、"
        "GET /api/rag/products/search?q=（商品名搜索）、POST /api/rag/build（重建知识库，等价于触发 rag_build 作业）。"
        "其中 /api/rag/status 返回索引文档数、嵌入模型名称（bge-small-en-v1.5(onnx-int8)）、向量维度 384、"
        "embedding_is_onnx、review_vector_coverage（total=499972、vectorized=122119）和 LLM 是否配置。"
        "索引构建支持断点续建，构建完成后写 DONE 与 metrics.json；若模型文件缺失，系统会降级为哈希词袋向量并明确标记 "
        "embedding_is_onnx=false，避免把降级结果误认为语义检索。前端页面通过 /api/rag/products/search 实现商品名搜索点选，"
        "通过 session_id 与 context_asin 实现多轮指代，页面顶部展示知识库规模与当前商品上下文条（详见 7.2.8 节）。"
    )
