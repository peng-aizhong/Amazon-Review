// 可视化中文标签：等级/原因/方法/预警类型等
export const anomalyLevel = {
  high: '高', medium: '中', low: '低', normal: '正常', insufficient: '证据不足'
}
export const userRiskLevel = {
  high: '高风险', medium: '中风险', low: '低风险', normal: '正常', insufficient: '证据不足'
}
export const riskLevel = {
  high: '高风险', medium: '中风险', low: '低风险', critical: '极高风险'
}
export const anomalyReason = {
  isolation_forest: '综合异常（孤立森林）',
  text_length_zscore: '文本长度异常',
  title_length_zscore: '标题长度异常',
  uppercase_ratio_zscore: '大写比例异常',
  exclamation_burst: '感叹号过多',
  burst_reviews: '短时密集评论',
  extreme_rating_pattern: '极端评分模式',
  high_frequency: '评论频率过高',
  wide_coverage: '覆盖面异常广',
  composite_high: '综合风险偏高',
  insufficient_samples: '评论数仅1~2条，样本不足',
  high_24h_burst: '24小时内集中评论',
  wide_coverage: '跨商品覆盖广',
  high_anomaly_ratio: '异常评论偏多',
  duplicate_reviews: '存在重复评论',
  risky_users: '涉及风险用户',
  low_rating: '低评分偏多',
  review_burst: '评论突增',
  rating_volatility: '评分波动大'
}
export const simMethod = {
  sha1: '完全重复（SHA1）',
  simhash: '近重复（SimHash）',
  minhash: '近重复（MinHash）',
  minhash_lsh: '近重复（MinHashLSH）'
}
export const alertType = {
  burst: '评论量突增',
  low_rating_ratio: '低评分比例升高',
  anomaly_cluster: '异常评论集中',
  user_burst: '单用户刷屏'
}
export const alertLevel = { high: '高', medium: '中', low: '低' }
export const ratingBucket = { low: '低分(≤2)', mid: '中分(2-4)', high: '高分(≥4)', all: '合计' }
export const nodeType = { user: '用户', product: '商品' }
export const modelName = {
  LinearRegression: '线性回归',
  RandomForest: '随机森林'
}

/** 预处理原因串（可能用 | 连接） */
export function reasonText(v) {
  if (!v) return ''
  return String(v).split('|').map(s => anomalyReason[s.trim()] || s.trim()).join('、')
}

export const evidenceLevel = {
  insufficient: '证据不足(1~2条)',
  low_confidence: '低置信度(3~5条)',
  preliminary: '初步评估(6~10条)',
  reliable: '综合判断(≥11条)'
}

export function evText(v) { return evidenceLevel[v] || v }
export function userLvText(v) { return userRiskLevel[v] || lvText(v) }
export function lvText(v) { return anomalyLevel[v] || riskLevel[v] || v }
export function riskText(v) { return riskLevel[v] || v }
export function simText(v) { return simMethod[v] || v }
export function alertTypeText(v) { return alertType[v] || v }
export function alertLvText(v) { return alertLevel[v] || v }
export function bucketText(v) { return ratingBucket[v] || v }
export function nodeText(v) { return nodeType[v] || v }
export function modelText(v) { return modelName[v] || v }

/** 预警说明：user_max_reviews_in_window=5 → 窗口内单用户最多 5 条 */
export function alertDesc(v) {
  if (!v) return ''
  let s = String(v)
  s = s.replace(/window reviews=(\d+) users=(\d+)/, '窗口 $1 条评论，$2 个用户')
  s = s.replace(/low_rating_ratio=([0-9.]+)/, '低评分占比 $1')
  s = s.replace(/anomaly_count=(\d+)/, '异常评论 $1 条')
  s = s.replace(/user_max_reviews_in_window=(\d+)/, '窗口内单用户最多 $1 条')
  return s
}

/** SQL 结果列名 → 中文（Hive 工作台图表/表头用） */
export const colLabel = {
  // 基础
  rating: '评分', review_count: '评论数', cnt: '数量', user_cnt: '用户数',
  product_cnt: '商品数', community_cnt: '社区数', group_count: '组数量',
  avg_rating: '平均评分', avg_risk: '平均风险分', avg_score: '平均异常分',
  avg_sim: '平均相似度', avg_reviews: '平均评论数', avg_len: '平均长度',
  avg_text_len: '平均文本长度', avg_anomaly: '平均异常占比', avg_dup: '平均重复占比',
  avg_user_risk: '平均用户风险', avg_users: '平均用户数', avg_high_ratio: '好评占比',
  avg_month_rating: '月均评分', avg_reviews_per_user: '人均评论数',
  rating_var: '评分方差', variance: '方差',
  // 时间
  review_date: '评论日期', review_year: '年份', month: '月份', ym: '年月',
  target_month: '预测月份', first_review: '首评日期', last_review: '末评日期',
  timestamp: '时间戳', timestamp_1: '时间1', timestamp_2: '时间2',
  ma_7d: '7日移动平均', moving_avg_review_count_7: '7日移动平均',
  delta: '环比变化量', change_ratio: '变化率', growth_pct: '增长率%',
  // 商品 / 用户
  product_title: '商品名称', title: '标题', parent_asin: '商品编号',
  user_id: '用户ID', user_id_1: '用户1', user_id_2: '用户2',
  user_label: '用户', review_id: '评论ID',
  user_type: '用户类型', purchase_type: '购买类型',
  // 异常 / 风险
  anomaly_level: '异常等级', anomaly_reason: '异常原因', anomaly_score: '异常分',
  score: '综合分', z_text: '文本Z分', risk_level: '风险等级',
  risk_score: '风险分', product_risk_score: '商品风险分', user_risk_score: '用户风险分',
  anomaly_ratio: '异常评论占比', dup_ratio: '重复占比', duplicate_ratio: '重复占比',
  user_risk_ratio: '风险用户占比', burst_score: '突发分',
  low_rating_ratio: '低分占比', low_ratio: '低分占比', high_rating_ratio: '好评占比',
  verified_ratio: '认证购买占比', verified_pct: '认证购买占比%',
  // 重复评论
  similarity: '相似度', similarity_method: '相似度算法', sim_bucket: '相似度区间',
  text_preview: '评论摘要', text_1: '评论A', text_2: '评论B',
  group_size: '组规模', group_id: '分组',
  // 社区 / 图
  community_id: '社区', user_count: '用户数', product_count: '商品数',
  total_nodes: '总节点', size_bucket: '规模区间', deg_bucket: '评论次数区间',
  avg_degree: '平均度', degree: '度', utype: '用户类别',
  // 预测
  mape_linear: '线性回归MAPE%', mape_rf: '随机森林MAPE%',
  mae_linear: '线性回归MAE', mae_rf: '随机森林MAE',
  rmse_linear: '线性回归RMSE', rmse_rf: '随机森林RMSE',
  actual_cnt: '实际评论数', actual_review_count: '实际评论数',
  pred_linear: '线性回归预测', pred_rf: '随机森林预测',
  predicted_linear: '线性回归预测', predicted_random_forest: '随机森林预测',
  avg_mape_rf: '平均MAPE(RF)',
  // 分位数
  p50: '中位数P50', p90: 'P90', p99: 'P99', p25_len: '长度P25',
  p50_len: '长度P50', p75_len: '长度P75', p95_len: '长度P95',
  max_cnt: '最大值', avg_cnt: '平均值',
  // 排名
  rk: '排名', product_rank: '商品排名', pct_of_all: '占比%', cum_pct: '累计占比%',
  active_users: '活跃用户数', review_count_change: '评论数变化',
  review_count_change_ratio: '评论数变化率', text_length_mean: '平均文本长度',
  rating_bucket: '评分区间', rating_rank_asc: '评分排名(升)', review_rank: '评论数排名',
  helpful_vote: '有用票数', verified_purchase: '认证购买', text: '评论内容',
  asin: '商品ASIN', node_type: '节点类型', node_name: '节点名称',
  scope: '范围', period: '周期', granularity: '粒度', batch_id: '批次',
  low_rating_count: '低分数', verified_count: '认证数', rated_product_count: '有评分商品数',
  activity_span_days: '活跃天数', product_count: '商品数', median_interval_hours: '间隔中位数(时)',
  short_interval_count: '短间隔次数', review_frequency: '评论频率',
  frequency_score: '频率分', activity_score: '活跃度分', rating_pattern_score: '评分模式分',
  rating_variance: '评分方差', text_length_p25: '长度P25', text_length_p50: '长度P50',
  text_length_p75: '长度P75'
}

/** 列名转中文；未收录则原样返回 */
export function colText(name) {
  if (!name) return ''
  const k = String(name).toLowerCase()
  return colLabel[k] || colLabel[String(name)] || String(name)
}

/** 把查询结果里的枚举值也翻成中文（评分/等级/算法等） */
export function valText(col, v) {
  if (v === null || v === undefined) return v
  const s = String(v)
  const k = String(col).toLowerCase()
  if (k.includes('anomaly_level') || k === 'utype') return anomalyLevel[s] || lvText(s)
  if (k.includes('risk_level')) return riskLevel[s] || s
  if (k.includes('anomaly_reason') || k === 'risk_reason') return anomalyReason[s] || reasonText(s)
  if (k.includes('similarity_method')) return simMethod[s] || s
  if (k.includes('node_type')) return nodeType[s] || s
  return s
}
