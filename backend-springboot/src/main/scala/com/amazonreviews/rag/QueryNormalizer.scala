package com.amazonreviews.rag

/**
 * 中英查询词规范化：用户中文提问、语料为英文评论。
 * 将常见领域词映射为英文检索词，附加到查询文本（BM25 关键词 + 向量输入都受益）。
 * 覆盖商品问答高频词；未命中的词保留原样（ASIN/英文词天然兼容）。
 */
object QueryNormalizer {

  private val dict: Map[String, String] = Map(
    // 续航/电源
    "续航" -> "battery life", "电池" -> "battery", "充电" -> "charging", "电量" -> "battery",
    "掉电" -> "battery drain", "耗电" -> "power consumption",
    // 声音/影音
    "音质" -> "sound quality", "声音" -> "sound", "噪音" -> "noise", "杂音" -> "static noise",
    "麦克风" -> "microphone", "话筒" -> "microphone", "扬声器" -> "speaker",
    "降噪" -> "noise cancelling", "低音" -> "bass", "高音" -> "treble",
    // 屏幕/显示
    "屏幕" -> "screen", "显示" -> "display", "分辨率" -> "resolution", "亮度" -> "brightness",
    "触屏" -> "touch screen",
    // 性能/硬件
    "性能" -> "performance", "速度" -> "speed", "卡顿" -> "slow lag", "发热" -> "overheat",
    "散热" -> "heating", "内存" -> "memory", "存储" -> "storage", "处理器" -> "processor",
    // 质量/故障
    "质量" -> "quality", "问题" -> "problem", "故障" -> "defect broken", "坏了" -> "broken",
    "损坏" -> "damaged", "耐用" -> "durable", "做工" -> "build quality", "材质" -> "material",
    // 体验/服务
    "价格" -> "price", "性价比" -> "value for money", "值得" -> "worth",
    "推荐" -> "recommend", "缺点" -> "drawback", "优点" -> "advantage",
    "差评" -> "negative review", "好评" -> "positive review",
    "物流" -> "shipping delivery", "快递" -> "delivery", "包装" -> "package",
    "客服" -> "customer service", "退货" -> "return refund", "保修" -> "warranty",
    "安装" -> "installation", "设置" -> "setup", "使用" -> "use experience",
    "连接" -> "connection", "蓝牙" -> "bluetooth", "兼容" -> "compatibility",
    "尺寸" -> "size", "重量" -> "weight", "外观" -> "appearance design",
    "评论" -> "review", "评价" -> "review", "评分" -> "rating",
    "虚假" -> "fake review", "异常" -> "anomaly", "风险" -> "risk", "重复" -> "duplicate",
    "趋势" -> "trend", "对比" -> "compare", "怎么样" -> "how is", "如何" -> "how",
    "好不好" -> "is good", "为什么" -> "why"
  )

  /** 输入问题 → (规范化查询文本, 识别出的英文补充词) */
  def normalize(question: String): String = {
    var q = question
    dict.toSeq.sortBy(-_._1.length).foreach { case (zh, en) =>
      if (q.contains(zh)) q = q.replace(zh, s" $en ")
    }
    q.replaceAll("\\s+", " ").trim
  }
}
