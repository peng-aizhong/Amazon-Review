<template>
  <div>
    <h2>Hive 数据分析工作台</h2>
    <p class="hint">
      自己写 SQL 查询 Hive 数据仓库 · 查询结果自动推荐图表 · 仅允许 SELECT/SHOW/DESCRIBE（禁 DDL/DML）
    </p>

    <div class="workbench">
      <!-- 左：表浏览 -->
      <aside class="tables">
        <h3>数据表（{{ tables.length }}）</h3>
        <div class="search-box">
          <input v-model="tableFilter" placeholder="搜索表名" />
        </div>
        <div
          v-for="t in filteredTables" :key="t.table"
          class="table-item" :class="{ active: currentTable === t.table }"
          @click="loadSchema(t.table)"
        >
          <div class="t-name">{{ t.table }}</div>
          <div class="t-cnt">{{ Number(t.row_count).toLocaleString() }} 行</div>
        </div>
      </aside>

      <!-- 中：SQL 编辑 + 结果 -->
      <main class="main">
        <div class="sql-bar">
          <button class="btn-primary" :disabled="running" @click="execSql">
            {{ running ? '执行中…' : '▶ 执行 SQL' }}
          </button>
          <button @click="sql = ''">清空</button>
          <select v-model="tpl" @change="applyTpl">
            <option value="">载入模板…</option>
            <option v-for="(t, i) in templates" :key="i" :value="i">{{ t.name }}</option>
          </select>
          <button v-if="lastResult" @click="showChart = !showChart">
            {{ showChart ? '看数据' : '看图表' }}
          </button>
          <span class="dim" v-if="lastResult">
            {{ lastResult.row_count }} 行 · {{ lastResult.elapsed_ms }} ms
          </span>
        </div>

        <textarea
          v-model="sql" class="sql-editor" rows="7"
          placeholder="SELECT rating, COUNT(*) AS review_count FROM reviews GROUP BY rating ORDER BY rating"
          spellcheck="false"
        ></textarea>

        <div class="err" v-if="errorMsg">{{ errorMsg }}</div>

        <!-- 表结构 -->
        <div class="panel" v-if="schema.length">
          <h3>表结构：{{ currentTable }}
            <button @click="insertTable">插入到 SQL</button>
          </h3>
          <table>
            <thead><tr><th>字段</th><th>类型</th></tr></thead>
            <tbody>
              <tr v-for="(f, i) in schema" :key="i">
                <td class="mono">{{ f.col_name }}</td>
                <td class="dim">{{ f.data_type }}</td>
              </tr>
            </tbody>
          </table>
        </div>

        <!-- 结果 -->
        <div class="panel" v-if="lastResult">
          <h3>查询结果</h3>
          <div v-if="!showChart && lastResult.rows.length" class="result-wrap">
            <table>
              <thead><tr><th v-for="c in lastResult.columns" :key="c" :title="c">{{ colText(c) }}</th></tr></thead>
              <tbody>
                <tr v-for="(r, i) in lastResult.rows" :key="i">
                  <td v-for="c in lastResult.columns" :key="c" class="mono">{{ valText(c, r[c]) }}</td>
                </tr>
              </tbody>
            </table>
          </div>
          <div v-show="showChart && lastResult.rows.length" class="chart-wrap">
            <div class="chart-bar">
              <select v-model="chartType">
                <option value="bar">柱状图</option>
                <option value="line">折线图</option>
                <option value="pie">环形图</option>
              </select>
              <select v-model="xField"><option v-for="c in lastResult.columns" :key="c" :value="c">X：{{ colText(c) }}</option></select>
              <select v-model="yField"><option v-for="c in lastResult.columns" :key="c" :value="c">Y：{{ colText(c) }}</option></select>
              <span class="dim">图表由实际查询结果渲染 · 坐标轴已译为中文</span>
            </div>
            <div ref="chartRef" class="chart"></div>
          </div>
        </div>
      </main>

      <!-- 右：历史 + 模板 -->
      <aside class="right">
        <h3>查询历史</h3>
        <div v-for="(h, i) in history" :key="i" class="hist-item" @click="sql = h.sql">
          <div class="hist-sql mono">{{ h.sql.slice(0, 50) }}</div>
          <div class="hist-meta">
            <span class="tag" :class="h.status === 'SUCCESS' ? 'low' : 'high'">{{ h.status }}</span>
            {{ h.rows }} 行 · {{ h.ms }}ms
          </div>
        </div>

        <h3>分析模板（{{ templates.length }}）</h3>
        <div v-for="(t, i) in templates" :key="'tpl'+i" class="tpl-item" @click="sql = t.sql">
          <strong>{{ t.name }}</strong>
          <span class="tpl-cat">{{ t.cat }}</span>
          <div class="dim">{{ t.desc }}</div>
        </div>
      </aside>
    </div>
  </div>
</template>

<script setup>
import { ref, computed, onMounted, nextTick, watch } from 'vue'
import * as echarts from 'echarts'
import axios from 'axios'
import { colText, valText } from '../labels.js'

const http = axios.create({ baseURL: '/api', timeout: 120000 })

const tables = ref([])
const tableFilter = ref('')
const currentTable = ref('')
const schema = ref([])
const sql = ref("SELECT rating, COUNT(*) AS review_count FROM reviews GROUP BY rating ORDER BY rating")
const errorMsg = ref('')
const running = ref(false)
const lastResult = ref(null)
const history = ref([])
const tpl = ref('')
const showChart = ref(false)
const chartType = ref('bar')
const xField = ref('')
const yField = ref('')
const chartRef = ref(null)
let chart

const templates = [
  // ========== 基础统计 ==========
  { name: '① 评分分布', desc: '各星级评论数', cat: '基础',
    sql: "SELECT CAST(rating AS INT) AS rating, COUNT(*) AS review_count FROM reviews GROUP BY rating ORDER BY rating" },
  { name: '② 年度评论量', desc: '按年统计', cat: '基础',
    sql: "SELECT SUBSTR(review_date,1,4) AS review_year, COUNT(*) AS review_count, ROUND(AVG(rating),2) AS avg_rating FROM reviews GROUP BY SUBSTR(review_date,1,4) ORDER BY review_year" },
  { name: '③ 月度趋势', desc: '按月评论量与均分', cat: '基础',
    sql: "SELECT SUBSTR(review_date,1,7) AS month, COUNT(*) AS review_count, ROUND(AVG(rating),2) AS avg_rating FROM reviews GROUP BY SUBSTR(review_date,1,7) ORDER BY month" },
  { name: '④ Top20 热门商品', desc: '评论量最高（含商品名）', cat: '基础',
    sql: "SELECT p.title AS product_title, COUNT(*) AS review_count, ROUND(AVG(r.rating),2) AS avg_rating FROM reviews r JOIN products p ON r.parent_asin=p.parent_asin GROUP BY p.title ORDER BY review_count DESC LIMIT 20" },
  { name: '⑤ 评分极差商品', desc: '争议最大（方差最高）', cat: '基础',
    sql: "SELECT p.title AS product_title, COUNT(*) AS review_count, ROUND(AVG(r.rating),2) AS avg_rating, ROUND(VARIANCE(r.rating),2) AS rating_var FROM reviews r JOIN products p ON r.parent_asin=p.parent_asin GROUP BY p.title HAVING COUNT(*) >= 10 ORDER BY rating_var DESC LIMIT 20" },

  // ========== 进阶分析 ==========
  { name: '⑥ 评分-文本长度', desc: '各星级平均文本长度', cat: '进阶',
    sql: "SELECT CAST(rating AS INT) AS rating, ROUND(AVG(LENGTH(text)),1) AS avg_text_len, COUNT(*) AS cnt FROM reviews GROUP BY rating ORDER BY rating" },
  { name: '⑦ 认证购买对比', desc: '认证 vs 非认证评分', cat: '进阶',
    sql: "SELECT CASE WHEN verified_purchase THEN '认证购买' ELSE '非认证' END AS purchase_type, COUNT(*) AS cnt, ROUND(AVG(rating),2) AS avg_rating, ROUND(AVG(LENGTH(text)),1) AS avg_text_len FROM reviews GROUP BY verified_purchase ORDER BY avg_rating" },
  { name: '⑧ 月度环比增长', desc: '评论量环比变化', cat: '进阶',
    sql: "WITH m AS (SELECT SUBSTR(review_date,1,7) AS month, COUNT(*) AS cnt FROM reviews GROUP BY SUBSTR(review_date,1,7)) SELECT month, cnt AS review_count, cnt - LAG(cnt) OVER (ORDER BY month) AS delta, ROUND((cnt - LAG(cnt) OVER (ORDER BY month)) * 100.0 / LAG(cnt) OVER (ORDER BY month), 2) AS growth_pct FROM m ORDER BY month" },
  { name: '⑨ 7日滚动均值', desc: '评论量 7 日移动平均', cat: '进阶',
    sql: "SELECT review_date, review_count, moving_avg_review_count_7 AS ma_7d, ROUND(review_count_change_ratio, 3) AS change_ratio FROM daily_statistics ORDER BY review_date DESC LIMIT 60" },
  { name: '⑩ 帕累托集中度', desc: 'Top 商品贡献占比', cat: '进阶',
    sql: "WITH t AS (SELECT parent_asin, COUNT(*) AS cnt, SUM(COUNT(*)) OVER () AS total, ROW_NUMBER() OVER (ORDER BY COUNT(*) DESC) AS rk, COUNT(*) OVER () AS n FROM reviews GROUP BY parent_asin) SELECT rk AS product_rank, cnt AS review_count, ROUND(cnt*100.0/total, 2) AS pct_of_all, ROUND(SUM(cnt) OVER (ORDER BY rk)*100.0/total, 2) AS cum_pct FROM t WHERE rk <= 20 ORDER BY rk" },
  { name: '⑪ 用户活跃分位', desc: '用户评论数分位数', cat: '进阶',
    sql: "SELECT percentile_approx(review_count, 0.5) AS p50, percentile_approx(review_count, 0.9) AS p90, percentile_approx(review_count, 0.99) AS p99, MAX(review_count) AS max_cnt, ROUND(AVG(review_count),2) AS avg_cnt FROM user_statistics" },
  { name: '⑫ 窗口排名 Top 用户', desc: 'ROW_NUMBER 高风险用户', cat: '进阶',
    sql: "SELECT user_id, review_count, ROUND(user_risk_score,3) AS risk_score, anomaly_level, ROW_NUMBER() OVER (ORDER BY user_risk_score DESC) AS rk FROM user_anomaly_results WHERE anomaly_level <> 'normal' ORDER BY risk_score DESC LIMIT 20" },

  // ========== 异常检测专题 ==========
  { name: '⑬ 异常等级分布', desc: '评论异常等级', cat: '异常检测',
    sql: "SELECT anomaly_level, COUNT(*) AS cnt, ROUND(AVG(anomaly_score),3) AS avg_score FROM review_anomaly_results GROUP BY anomaly_level ORDER BY cnt DESC" },
  { name: '⑭ 异常原因拆解', desc: '异常原因 TOP', cat: '异常检测',
    sql: "SELECT anomaly_reason, COUNT(*) AS cnt FROM review_anomaly_results WHERE anomaly_level <> 'normal' GROUP BY anomaly_reason ORDER BY cnt DESC" },
  { name: '⑮ 异常评分分布', desc: '异常 vs 正常评分对比', cat: '异常检测',
    sql: "SELECT anomaly_level, CAST(rating AS INT) AS rating, COUNT(*) AS cnt FROM review_anomaly_results GROUP BY anomaly_level, rating ORDER BY anomaly_level, rating" },
  { name: '⑯ Z-Score 极端文本', desc: '文本长度最异常评论', cat: '异常检测',
    sql: "SELECT review_id, user_id, parent_asin, rating, ROUND(zscore_text_length,2) AS z_text, ROUND(anomaly_score,3) AS score FROM review_anomaly_results WHERE ABS(zscore_text_length) > 3 ORDER BY ABS(zscore_text_length) DESC LIMIT 20" },

  // ========== 重复评论专题 ==========
  { name: '⑰ 相似度分布', desc: '重复对相似度区间', cat: '重复评论',
    sql: "SELECT similarity_method, CASE WHEN similarity >= 0.95 THEN 'A 0.95+' WHEN similarity >= 0.90 THEN 'B 0.90-0.95' WHEN similarity >= 0.80 THEN 'C 0.80-0.90' ELSE 'D <0.80' END AS sim_bucket, COUNT(*) AS cnt FROM duplicate_review_pairs GROUP BY similarity_method, CASE WHEN similarity >= 0.95 THEN 'A 0.95+' WHEN similarity >= 0.90 THEN 'B 0.90-0.95' WHEN similarity >= 0.80 THEN 'C 0.80-0.90' ELSE 'D <0.80' END ORDER BY similarity_method, sim_bucket" },
  { name: '⑱ 跨用户相似评论', desc: '不同用户发的相似内容', cat: '重复评论',
    sql: "SELECT user_id_1, user_id_2, ROUND(similarity,3) AS similarity, SUBSTR(text_1,1,60) AS text_preview, timestamp_1, timestamp_2 FROM duplicate_review_pairs WHERE user_id_1 <> user_id_2 ORDER BY similarity DESC LIMIT 20" },
  { name: '⑲ 重复组规模', desc: '每组重复评论条数', cat: '重复评论',
    sql: "SELECT review_count AS group_size, COUNT(*) AS group_count, ROUND(AVG(average_similarity),3) AS avg_sim, ROUND(AVG(user_count),2) AS avg_users FROM duplicate_review_groups GROUP BY review_count ORDER BY review_count LIMIT 30" },

  // ========== 用户与社区 ==========
  { name: '⑳ 用户风险分层', desc: '风险等级 × 画像', cat: '用户风险',
    sql: "SELECT anomaly_level, COUNT(*) AS user_cnt, ROUND(AVG(user_risk_score),3) AS avg_risk, ROUND(AVG(review_count),1) AS avg_reviews, ROUND(AVG(high_rating_ratio),3) AS avg_high_ratio FROM user_anomaly_results GROUP BY anomaly_level ORDER BY avg_risk DESC" },
  { name: '㉑ 用户风险原因', desc: '触发原因计数', cat: '用户风险',
    sql: "SELECT anomaly_reason, COUNT(*) AS cnt, ROUND(AVG(user_risk_score),3) AS avg_risk FROM user_anomaly_results WHERE anomaly_reason IS NOT NULL AND anomaly_reason <> '' GROUP BY anomaly_reason ORDER BY cnt DESC" },
  { name: '㉒ 社区规模分布', desc: 'Louvain 社区大小', cat: '社区发现',
    sql: "SELECT CASE WHEN total_nodes >= 100 THEN 'A 大社区(100+)' WHEN total_nodes >= 20 THEN 'B 中社区(20-99)' WHEN total_nodes >= 5 THEN 'C 小社区(5-19)' ELSE 'D 微社区(<5)' END AS size_bucket, COUNT(*) AS community_cnt, SUM(total_nodes) AS total_nodes, ROUND(AVG(avg_product_rating),2) AS avg_rating FROM graph_community_results GROUP BY CASE WHEN total_nodes >= 100 THEN 'A 大社区(100+)' WHEN total_nodes >= 20 THEN 'B 中社区(20-99)' WHEN total_nodes >= 5 THEN 'C 小社区(5-19)' ELSE 'D 微社区(<5)' END ORDER BY size_bucket" },
  { name: '㉓ 混合社区排行', desc: '用户+商品混合社区 TOP', cat: '社区发现',
    sql: "SELECT community_id, user_count, product_count, total_nodes, ROUND(avg_product_rating,2) AS avg_rating, ROUND(low_rating_ratio,3) AS low_ratio FROM graph_community_results WHERE user_count > 0 AND product_count > 0 ORDER BY total_nodes DESC LIMIT 20" },

  // ========== 商品风险与趋势 ==========
  { name: '㉔ 商品风险排行', desc: '高风险商品 TOP（含名称）', cat: '商品风险',
    sql: "SELECT product_title, ROUND(product_risk_score,3) AS risk_score, risk_level, ROUND(anomaly_ratio,3) AS anomaly_ratio, ROUND(duplicate_ratio,3) AS dup_ratio, review_count FROM product_risk_results WHERE parent_asin <> 'parent_asin' ORDER BY product_risk_score DESC LIMIT 20" },
  { name: '㉕ 风险漏斗', desc: '各风险等级特征均值', cat: '商品风险',
    sql: "SELECT risk_level, COUNT(*) AS product_cnt, ROUND(AVG(product_risk_score),3) AS avg_risk, ROUND(AVG(anomaly_ratio),3) AS avg_anomaly, ROUND(AVG(duplicate_ratio),3) AS avg_dup, ROUND(AVG(user_risk_ratio),3) AS avg_user_risk FROM product_risk_results WHERE parent_asin <> 'parent_asin' GROUP BY risk_level ORDER BY avg_risk DESC" },
  { name: '㉖ 预测模型对比', desc: 'LR vs RF 预测误差', cat: '趋势预测',
    sql: "SELECT target_month, ROUND(mape_linear,2) AS mape_linear, ROUND(mape_rf,2) AS mape_rf, ROUND(mae_linear,2) AS mae_linear, ROUND(mae_rf,2) AS mae_rf FROM product_trend_predictions ORDER BY mape_rf LIMIT 20" },
  { name: '㉗ 月度预测汇总', desc: '各月实际 vs 预测', cat: '趋势预测',
    sql: "SELECT target_month, SUM(actual_review_count) AS actual_cnt, SUM(predicted_linear) AS pred_linear, SUM(predicted_random_forest) AS pred_rf, ROUND(AVG(mape_rf),2) AS avg_mape_rf FROM product_trend_predictions GROUP BY target_month ORDER BY target_month" },

  // ========== 高级分析 ==========
  { name: '㉘ 用户评分漂移', desc: '同用户近期 vs 历史评分', cat: '高级',
    sql: "WITH u AS (SELECT user_id, SUBSTR(review_date,1,7) AS ym, AVG(rating) AS m_rating, COUNT(*) AS cnt FROM reviews GROUP BY user_id, SUBSTR(review_date,1,7)) SELECT ym, COUNT(*) AS active_users, ROUND(AVG(m_rating),3) AS avg_month_rating, ROUND(AVG(cnt),2) AS avg_reviews_per_user FROM u GROUP BY ym ORDER BY ym" },
  { name: '㉙ 高低分用户对比', desc: '习惯打极端分的用户', cat: '高级',
    sql: "SELECT CASE WHEN high_rating_ratio >= 0.9 THEN 'A 好评控' WHEN low_rating_ratio >= 0.5 THEN 'B 差评控' ELSE 'C 正常' END AS user_type, COUNT(*) AS user_cnt, ROUND(AVG(review_count),2) AS avg_reviews, ROUND(AVG(avg_rating),2) AS avg_rating FROM user_anomaly_results GROUP BY CASE WHEN high_rating_ratio >= 0.9 THEN 'A 好评控' WHEN low_rating_ratio >= 0.5 THEN 'B 差评控' ELSE 'C 正常' END ORDER BY user_type" },
  { name: '㉚ 双指标交叉', desc: '异常评论 × 商品风险', cat: '高级',
    sql: "SELECT pr.risk_level, ra.anomaly_level, COUNT(*) AS cnt FROM review_anomaly_results ra JOIN product_risk_results pr ON ra.parent_asin = pr.parent_asin WHERE pr.parent_asin <> 'parent_asin' GROUP BY pr.risk_level, ra.anomaly_level ORDER BY pr.risk_level, cnt DESC" },
  { name: '㉛ 文本长度分位', desc: '评论长度分布', cat: '高级',
    sql: "SELECT percentile_approx(LENGTH(text), 0.25) AS p25_len, percentile_approx(LENGTH(text), 0.5) AS p50_len, percentile_approx(LENGTH(text), 0.75) AS p75_len, percentile_approx(LENGTH(text), 0.95) AS p95_len, ROUND(AVG(LENGTH(text)),1) AS avg_len FROM reviews" },
  { name: '㉜ 验证购买时序', desc: '认证购买比例变化', cat: '高级',
    sql: "SELECT SUBSTR(review_date,1,4) AS review_year, COUNT(*) AS cnt, ROUND(SUM(CASE WHEN verified_purchase THEN 1 ELSE 0 END)*100.0/COUNT(*),2) AS verified_pct, ROUND(AVG(rating),2) AS avg_rating FROM reviews GROUP BY SUBSTR(review_date,1,4) ORDER BY review_year" },
  { name: '㉝ 商品首评-末评', desc: '生命周期与热度', cat: '高级',
    sql: "SELECT p.title AS product_title, MIN(r.review_date) AS first_review, MAX(r.review_date) AS last_review, COUNT(*) AS review_count, ROUND(AVG(r.rating),2) AS avg_rating FROM reviews r JOIN products p ON r.parent_asin=p.parent_asin GROUP BY p.title HAVING COUNT(*) >= 20 ORDER BY review_count DESC LIMIT 20" },
  { name: '㉞ 多表联合画像', desc: '高风险商品完整画像', cat: '高级',
    sql: "SELECT pr.product_title, ROUND(pr.product_risk_score,3) AS risk_score, pr.risk_level, pr.review_count, ROUND(pr.avg_rating,2) AS avg_rating, ROUND(ps.low_rating_ratio,3) AS low_ratio, ROUND(ps.verified_purchase_ratio,3) AS verified_ratio FROM product_risk_results pr LEFT JOIN product_statistics ps ON pr.parent_asin = ps.parent_asin WHERE pr.parent_asin <> 'parent_asin' AND pr.risk_level IN ('high','medium') ORDER BY pr.product_risk_score DESC LIMIT 20" },
  { name: '㉟ 综合异常评分', desc: '综合评分 TOP 异常评论', cat: '高级',
    sql: "SELECT review_id, user_id, parent_asin, rating, ROUND(anomaly_score,3) AS score, anomaly_reason, review_date FROM review_anomaly_results WHERE anomaly_level = 'high' ORDER BY anomaly_score DESC LIMIT 20" }
]

const filteredTables = computed(() => {
  const q = tableFilter.value.toLowerCase()
  return tables.value.filter(t => !q || t.table.toLowerCase().includes(q))
})

function applyTpl() {
  if (tpl.value === '') return
  sql.value = templates[Number(tpl.value)].sql
  tpl.value = ''
}

async function loadTables() {
  try {
    const d = await http.get('/hive/tables').then(r => r.data)
    tables.value = d.data || []
  } catch (e) { console.error(e) }
}

async function loadSchema(t) {
  currentTable.value = t
  try {
    const d = await http.get(`/hive/tables/${t}/schema`).then(r => r.data)
    schema.value = (d.data || []).map(r => ({ col_name: r.col_name || r['col_name'] || Object.values(r)[0], data_type: r.data_type || Object.values(r)[1] }))
  } catch (e) { errorMsg.value = e.message }
}

function insertTable() {
  sql.value += `\nFROM ${currentTable.value}`
}

function pickXY(cols) {
  if (!cols || !cols.length) return
  // 指标列（作 Y）：计数/求和/均值/分数/占比/误差
  const isMetric = (c) => /(^|_)(count|cnt|sum|total|num|avg|mean|score|ratio|pct|percent|mae|mape|rmse|variance|degree|len|length|frequency)$/i.test(c)
    || /(count|cnt|sum|total|avg|mean|score|ratio|pct|mae|mape|rmse)$/i.test(c)
  // 维度列（作 X）：名称/ID/日期/类型/等级/区间
  const isDim = (c) => /(name|title|id$|_id$|date|month|year|ym$|type|level|bucket|method|reason|category|class|group|status|scope|period|label|user_type|purchase)/i.test(c)
  const y = cols.find(c => isMetric(c) && !isDim(c)) || cols.find(c => isMetric(c))
    || cols.find(c => c !== cols[0]) || cols[0]
  const x = cols.find(c => c !== y && isDim(c)) || cols.find(c => c !== y) || cols[0]
  xField.value = x
  yField.value = y
}

async function execSql() {
  running.value = true
  errorMsg.value = ''
  try {
    const d = await http.post('/hive/query', { sql: sql.value }).then(r => r.data)
    const res = d.data || {}
    lastResult.value = res
    pickXY(res.columns)
    loadHistory()
    // 若当前在看图表，立即重画
    if (showChart.value) await nextTick(renderChart)
  } catch (e) {
    errorMsg.value = e.response?.data?.message || e.message
    lastResult.value = null
  }
  running.value = false
}

async function loadHistory() {
  try {
    const d = await http.get('/hive/history').then(r => r.data)
    history.value = d.data || []
  } catch (e) { /* 忽略 */ }
}

function renderChart() {
  const el = chartRef.value
  if (!lastResult.value || !el) return
  // 容器可能是 v-show 切换出来的，必须重新 init 并确保有宽高
  if (chart) {
    try { chart.dispose() } catch (_) {}
    chart = null
  }
  chart = echarts.init(el)
  const rows = lastResult.value.rows || []
  const xName = colText(xField.value)
  const yName = colText(yField.value)
  const clip = (s, n = 12) => {
    const t = String(s ?? '')
    return t.length > n ? t.slice(0, n) + '…' : t
  }
  // 分类轴取值也尽量译成中文（等级/算法/类型等）
  const xs = rows.map(r => clip(valText(xField.value, r[xField.value]), 14))
  const ys = rows.map(r => Number(r[yField.value]) || 0)
  const isPie = chartType.value === 'pie'
  const opt = {
    backgroundColor: 'transparent',
    animation: true,
    title: {
      text: isPie ? `${yName}（按${xName}）` : `${yName} · ${xName}`,
      left: 'center', top: 4,
      textStyle: { color: '#334155', fontSize: 13, fontWeight: 600 }
    },
    grid: { left: 64, right: 24, top: 52, bottom: 72, containLabel: true },
    tooltip: {
      trigger: isPie ? 'item' : 'axis',
      formatter: isPie ? undefined : (ps) => {
        const p = ps[0]
        return `${xName}：<b>${p.name}</b><br/>${yName}：<b>${p.value}</b>`
      }
    },
    xAxis: isPie ? undefined : {
      type: 'category', name: xName, data: xs,
      nameTextStyle: { color: '#5a6785' },
      axisLabel: {
        color: '#5a6785',
        interval: xs.length > 12 ? 'auto' : 0,
        rotate: xs.some(x => String(x).length > 6) ? 40 : 0,
        hideOverlap: true
      },
      axisTick: { alignWithLabel: true }
    },
    yAxis: isPie ? undefined : {
      type: 'value', name: yName,
      nameTextStyle: { color: '#5a6785' },
      axisLabel: { color: '#5a6785' }, splitLine: { lineStyle: { color: '#e6eaf2' } }
    },
    series: isPie
      ? [{
          type: 'pie', name: yName, radius: ['38%', '62%'],
          data: xs.map((x, i) => ({ name: x, value: ys[i] })),
          label: { color: '#5a6785', formatter: '{b}: {c}' },
          itemStyle: { borderRadius: 6, borderColor: '#fff', borderWidth: 2 }
        }]
      : [{
          name: yName, type: chartType.value, data: ys,
          itemStyle: { color: '#4f5df0', borderRadius: [6, 6, 0, 0] },
          smooth: chartType.value === 'line',
          areaStyle: chartType.value === 'line' ? { color: 'rgba(79,93,240,0.08)' } : undefined,
          barMaxWidth: 42,
          showSymbol: chartType.value === 'line'
        }]
  }
  chart.setOption(opt, true)
  // 等布局稳定后再校正尺寸，防止容器宽高为 0
  requestAnimationFrame(() => { try { chart && chart.resize() } catch (_) {} })
  setTimeout(() => { try { chart && chart.resize() } catch (_) {} }, 80)
}

watch([showChart, chartType, xField, yField, lastResult], () => {
  if (showChart.value) nextTick(renderChart)
})

onMounted(() => { loadTables(); loadHistory() })
</script>

<style scoped>
.workbench {
  display: grid; grid-template-columns: 220px 1fr 260px;
  gap: 14px; align-items: start;
}
.tables, .right {
  background: var(--panel); border: 1px solid var(--border); border-radius: 12px;
  padding: 12px 12px; max-height: 80vh; overflow: auto;
}
.table-item {
  padding: 7px 9px; border-radius: 8px; cursor: pointer; margin-bottom: 3px;
}
.table-item:hover { background: #eef0ff; }
.table-item.active { background: rgba(79,93,240,.12); border: 1px solid rgba(79,93,240,.3); }
.t-name { font-family: var(--mono); font-size: 12px; color: var(--text); }
.t-cnt { font-size: 11px; color: var(--text-3); }
.search-box input { width: 100%; margin-bottom: 8px; }
.main { min-width: 0; }
.sql-bar {
  display: flex; gap: 8px; align-items: center; margin-bottom: 8px; flex-wrap: wrap;
}
.btn-primary { background: var(--grad); border: none; color: #fff; font-weight: 650; }
.btn-primary:hover { filter: brightness(1.08); color: #fff; border: none; }
.sql-editor {
  width: 100%; font-family: var(--mono); font-size: 13px;
  background: var(--panel); border: 1px solid var(--border-strong);
  border-radius: 10px; padding: 12px 14px; color: var(--text);
  resize: vertical; line-height: 1.55; box-sizing: border-box;
}
.sql-editor:focus { outline: none; border-color: var(--brand); }
.err {
  margin-top: 8px; padding: 10px 12px; border-radius: 8px;
  background: #fee2e2; color: #b91c1c; font-size: 13px;
}
.result-wrap { max-height: 420px; overflow: auto; }
.hist-item {
  padding: 8px 9px; border-radius: 8px; cursor: pointer;
  margin-bottom: 6px; background: var(--panel-2);
}
.hist-item:hover { background: #eef0ff; }
.hist-sql { font-size: 11px; color: var(--text-2); word-break: break-all; }
.hist-meta { font-size: 11px; color: var(--text-3); margin-top: 4px; display: flex; gap: 6px; align-items: center; }
.tpl-item {
  padding: 8px 10px; border-radius: 8px; cursor: pointer;
  margin-bottom: 6px; border: 1px solid var(--border);
}
.tpl-item:hover { border-color: var(--brand); background: #eef0ff; }
.tpl-cat {
  display: inline-block; margin-left: 6px; padding: 1px 6px; border-radius: 999px;
  font-size: 10px; background: rgba(79,93,240,.12); color: var(--brand);
}
.chart-bar {
  display: flex; gap: 8px; align-items: center; margin-bottom: 10px; flex-wrap: wrap;
}
.chart { height: 340px; }
.dim { font-size: 11.5px; color: var(--text-3); }
</style>
