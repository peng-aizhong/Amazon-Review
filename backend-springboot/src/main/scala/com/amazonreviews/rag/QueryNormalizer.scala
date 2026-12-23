package com.amazonreviews.rag

/**
 * 中英查询词规范化：用户中文提问、语料为英文评论。
 *  - normalize()：品类词+属性词全部映射为英文检索词（BM25/向量用）；
 *  - locationTerms()：只给"能标识商品身份"的词（品类词+问题里的英文品牌词），
 *    供商品定位用。属性词（音质/质量/续航…）标识不了商品，不能拿来定位。
 */
object QueryNormalizer {

  // 属性/体验词：描述商品特征，不能用于商品定位
  private val attrDict: Map[String, String] = Map(
    "续航" -> "battery life", "电池" -> "battery", "充电" -> "charging", "电量" -> "battery",
    "掉电" -> "battery drain", "耗电" -> "power consumption",
    "音质" -> "sound quality", "声音" -> "sound", "噪音" -> "noise", "杂音" -> "static noise",
    "麦克风" -> "microphone", "话筒" -> "microphone", "扬声器" -> "speaker sound",
    "降噪" -> "noise cancelling", "低音" -> "bass", "高音" -> "treble",
    "屏幕" -> "screen", "显示" -> "display", "分辨率" -> "resolution", "亮度" -> "brightness",
    "触屏" -> "touch screen",
    "性能" -> "performance", "速度" -> "speed", "卡顿" -> "slow lag", "发热" -> "overheat",
    "散热" -> "heating", "内存" -> "memory", "存储" -> "storage", "处理器" -> "processor",
    "质量" -> "quality", "问题" -> "problem", "故障" -> "defect broken", "坏了" -> "broken",
    "损坏" -> "damaged", "耐用" -> "durable", "做工" -> "build quality", "材质" -> "material",
    "价格" -> "price", "性价比" -> "value for money", "值得" -> "worth",
    "推荐" -> "recommend", "缺点" -> "drawback", "优点" -> "advantage",
    "差评" -> "negative review", "好评" -> "positive review",
    "物流" -> "shipping delivery", "快递" -> "delivery", "包装" -> "package",
    "客服" -> "customer service", "退货" -> "return refund", "保修" -> "warranty",
    "安装" -> "installation", "设置" -> "setup", "使用" -> "use experience",
    "连接" -> "connection", "蓝牙连接" -> "bluetooth connection", "兼容" -> "compatibility",
    "尺寸" -> "size", "重量" -> "weight", "外观" -> "appearance design",
    "评论" -> "review", "评价" -> "review", "评分" -> "rating",
    "虚假" -> "fake review", "异常" -> "anomaly", "风险" -> "risk", "重复" -> "duplicate",
    "趋势" -> "trend", "对比" -> "compare", "怎么样" -> "how is", "如何" -> "how",
    "好不好" -> "is good", "为什么" -> "why"
  )

  // 品类词：能标识商品身份，可用于商品定位
  private val categoryDict: Map[String, String] = Map(
    "蓝牙耳机" -> "bluetooth headphones", "耳机" -> "headphones earbuds",
    "音箱" -> "speaker", "音响" -> "audio speaker", "收音机" -> "radio",
    "天气收音机" -> "weather radio", "对讲机" -> "walkie talkie",
    "充电器" -> "charger", "数据线" -> "charging cable", "充电宝" -> "power bank",
    "移动电源" -> "power bank", "适配器" -> "adapter", "插排" -> "power strip",
    "键盘" -> "keyboard", "鼠标" -> "mouse", "摄像头" -> "webcam",
    "显示器" -> "monitor", "投影仪" -> "projector", "电视" -> "television",
    "路由器" -> "router", "硬盘" -> "hard drive", "U盘" -> "usb drive",
    "笔记本" -> "laptop", "平板" -> "tablet", "手机" -> "phone case",
    "手表" -> "smartwatch", "相机" -> "camera", "打印机" -> "printer",
    "扫地机" -> "robot vacuum", "吸尘器" -> "vacuum cleaner",
    "风扇" -> "fan", "加湿器" -> "humidifier", "空气净化器" -> "air purifier",
    "电饭煲" -> "rice cooker", "咖啡机" -> "coffee machine",
    "游戏手柄" -> "game controller",
    "保护壳" -> "phone case cover", "支架" -> "mount stand",
    "线缆" -> "cable", "遥控器" -> "remote control"
  )

  private val stopwords: Set[String] = Set(
    "how", "what", "why", "when", "this", "that", "these", "those", "with", "for",
    "and", "the", "good", "best", "nice", "great", "does", "can", "should", "about",
    "review", "reviews", "product", "item", "worth", "is", "are", "was", "have"
  )

  private val dict: Map[String, String] = categoryDict ++ attrDict

  /** 全量映射：BM25 关键词 + 向量输入 */
  def normalize(question: String): String = {
    var q = question
    dict.toSeq.sortBy(-_._1.length).foreach { case (zh, en) =>
      if (q.contains(zh)) q = q.replace(zh, s" $en ")
    }
    q.replaceAll("\\s+", " ").trim
  }

  /** 商品定位词：品类词的英文 + 问题里的英文品牌词（≥4 字符、非停用词） */
  def locationTerms(question: String): Seq[String] = {
    val fromCat = categoryDict.filterKeys(question.contains).values.toSeq
      .flatMap(_.split("\\s+")).filter(_.length >= 4)
    val asciiWords = question.split("[^A-Za-z]+")
      .filter(w => w.length >= 4 && !stopwords(w.toLowerCase))
      .map(_.toLowerCase)
    (fromCat ++ asciiWords).distinct.take(5)
  }
}
