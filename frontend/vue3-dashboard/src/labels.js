// 可视化中文标签：等级/原因/方法/预警类型等
export const anomalyLevel = {
  high: '高', medium: '中', low: '低', normal: '正常'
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
