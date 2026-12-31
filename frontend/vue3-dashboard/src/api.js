import axios from 'axios'

const http = axios.create({ baseURL: '/api', timeout: 300000 })

async function get(url, params) {
  const res = await http.get(url, { params })
  const d = res.data
  if (d && d.code !== undefined && d.code !== 0) throw new Error(d.message || `code ${d.code}`)
  return d && d.data !== undefined ? d.data : d
}
async function post(url, body) {
  const res = await http.post(url, body)
  const d = res.data
  if (d && d.code !== undefined && d.code !== 0) throw new Error(d.message || `code ${d.code}`)
  return d && d.data !== undefined ? d.data : d
}

export default {
  // 任务
  runJob: (job) => post(`/jobs/run?job=${job}`),
  jobStatus: () => get('/jobs/status'),
  // 真实数据
  overview: () => get('/data/overview'),
  compare: (asin1, asin2) => get('/data/compare', { asin1, asin2 }),
  productDetail: (asin) => get('/data/product/detail', { asin }),
  userDetail: (user_id) => get('/data/user/detail', { user_id }),
  searchProducts: (q, limit = 8) => get('/products/search', { q, limit }),
  statsRating: () => get('/data/stats/rating'),
  statsText: () => get('/data/stats/text'),
  statsTextByRating: () => get('/data/stats/text-by-rating'),
  statsTime: () => get('/data/stats/time'),
  statsTopProducts: () => get('/data/stats/top-products'),
  statsUserTail: () => get('/data/stats/user-tail'),
  anomalyDist: () => get('/data/anomaly/dist'),
  anomalyReasons: () => get('/data/anomaly/reasons'),
  anomalyList: (level) => get('/data/anomaly/list', { level }),
  dupSummary: () => get('/data/duplicate/summary'),
  dupList: (method) => get('/data/duplicate/list', { method }),
  usersOverview: () => get('/data/users/overview'),
  usersAnomaly: (params = {}) => get('/data/users/anomaly', params),
  usersLevel: () => get('/data/users/level-dist'),
  usersDetail: (userId) => get('/data/users/' + encodeURIComponent(userId) + '/detail'),
  graphOverview: () => get('/data/graph/overview'),
  riskDist: () => get('/data/risk/dist'),
  riskTop: () => get('/data/risk/top'),
  riskList: (level, q = '', sort = '') => get('/data/risk/list', { level, q, sort }),
  riskDetail: (asin) => get('/data/risk/detail', { asin }),
  trendMetrics: () => get('/data/trend/metrics'),
  trendClassification: () => get('/data/trend/classification'),
  trendSeries: (asin) => get('/data/trend/series', { asin }),
  trendTopProducts: () => get('/data/trend/top-products'),
  sentimentMetrics: () => get('/data/sentiment/metrics'),
  sentimentBert: () => get('/data/sentiment/bert'),
  sentimentSummary: () => get('/data/sentiment/summary'),
  sentimentMismatches: () => get('/data/sentiment/mismatches'),
  reviewText: (user_id, parent_asin, title) =>
    get('/data/sentiment/review-text', { user_id, parent_asin, title }),
  clusterMetrics: () => get('/data/clusters/metrics'),
  clusterKEvaluation: () => get('/data/clusters/k-evaluation'),
  clusterSeedStability: () => get('/data/clusters/seed-stability'),
  clusterProfile: () => get('/data/clusters/profile'),
  clusterProducts: (cluster) => get('/data/clusters/products', { cluster }),
  explainTrend: () => get('/data/explain/trend'),
  explainSentiment: () => get('/data/explain/sentiment'),
  explainKMeans: () => get('/data/explain/kmeans'),
  aiStatus: () => get('/ai/status'),
  explainProductRisk: (body) => post('/ai/product-risk/explain', body),
  explainProductRiskLast: () => get('/ai/product-risk/last'),
  // RAG 智能问答
  ragAsk: (body) => post('/rag/ask', body),
  ragLast: () => get('/rag/last'),
  ragStatus: () => get('/rag/status'),
  ragBuild: () => post('/rag/build', {}),
  ragSearchProducts: (q, limit) => get('/rag/products/search', { q, limit }),
  ragFeatured: (limit = 8) => get('/rag/products/featured', { limit }),
  // 智能体 Agent
  agentStatus: () => get('/agent/status'),
  agentTools: () => get('/agent/tools'),
  agentChat: (body) => post('/agent/chat', body),
  agentHistory: () => get('/agent/history'),
  agentClear: (body) => post('/agent/clear', body),
  alerts: () => get('/data/alerts'),
  alertsStats: () => get('/data/alerts/stats'),
  flinkStats: () => get('/data/flink/stats'),
  // 真实外部实时流接入（方案 A）
  liveStart: () => post('/stream/live/start'),
  liveStop: () => post('/stream/live/stop'),
  liveStatus: () => get('/stream/live/status'),
  // 数据规模实时统计
  experiments: () => get('/experiments')
}
