<template>
  <div>
    <div class="page-head">
      <h2>商品详情分析</h2>
      <div class="search-box">
        <input v-model="keyword" class="ask-input" placeholder="输入商品名称搜索或直接粘贴 ASIN，如 B09XXJ5XNG"
               @input="onInput" @keyup.enter="loadCurrent" />
        <button class="btn-primary" @click="loadCurrent">查询</button>
      </div>
    </div>
    <div class="suggest" v-if="suggestions.length">
      <div v-for="p in suggestions" :key="p.parent_asin" class="sug-item" @click="choose(p)">
        <span class="mono">{{ p.parent_asin }}</span>
        <span class="sug-title">{{ p.product_title }}</span>
      </div>
    </div>
    <div class="quick-row" v-if="quickPicks.length">
      <span class="dim">快速查看：</span>
      <span v-for="p in quickPicks" :key="p.parent_asin" class="chip" @click="loadByAsin(p.parent_asin)">
        {{ (p.product_title || p.parent_asin).slice(0, 28) }}
      </span>
    </div>
    <p class="err" v-if="error">{{ error }}</p>
    <p class="dim" v-if="!data && !error">输入商品名称或 ASIN 后回车查询，可查看该商品的基础信息、风险指标、聚类归属、评分分布、月度趋势和代表评论。也可以在风险列表页点击商品名称直接进入。</p>

    <template v-if="data">
      <div class="panel">
        <h3>
          {{ data.product.title || data.asin }}
          <span class="mono dim small">{{ data.asin }}</span>
        </h3>
        <div class="meta-grid">
          <div><span class="dim">分类</span><span>{{ data.product.main_category || '-' }}</span></div>
          <div><span class="dim">品牌</span><span>{{ data.product.store || '-' }}</span></div>
          <div><span class="dim">价格</span><span>{{ data.product.price || '未标注' }}</span></div>
          <div><span class="dim">平均评分</span><span>{{ data.product.average_rating || '-' }}</span></div>
          <div><span class="dim">评分数量</span><span>{{ data.product.rating_number || '-' }}</span></div>
          <div><span class="dim">聚类标签</span><span>{{ data.cluster.cluster_label || '未纳入聚类' }}</span></div>
        </div>
      </div>

      <div class="row2">
        <div class="panel">
          <h3>风险评估</h3>
          <template v-if="data.risk.risk_level">
            <div class="risk-line">
              <span class="tag" :class="data.risk.risk_level">{{ riskText(data.risk.risk_level) }}</span>
              <span>综合风险分 <strong>{{ fmt(data.risk.product_risk_score) }}</strong></span>
              <span class="dim">评论数 {{ data.risk.review_count }}</span>
            </div>
            <div class="metrics-list">
              <div><span class="dim">低评分率</span><span>{{ fmt(data.risk.low_rating_ratio) }}</span></div>
              <div><span class="dim">异常评论比例</span><span>{{ fmt(data.risk.anomaly_ratio) }}</span></div>
              <div><span class="dim">重复评论比例</span><span>{{ fmt(data.risk.duplicate_ratio) }}</span></div>
              <div><span class="dim">风险用户比例</span><span>{{ fmt(data.risk.user_risk_ratio) }}</span></div>
              <div><span class="dim">评论突增分</span><span>{{ fmt(data.risk.burst_score) }}</span></div>
            </div>
            <div class="dim small risk-reason" v-if="data.risk.risk_reason">风险原因：{{ data.risk.risk_reason }}</div>
            <div class="link-row">
              <router-link :to="{ path: '/compare' }" class="dim">去商品对比页比较其他商品 →</router-link>
            </div>
          </template>
          <div class="dim" v-else>该商品暂无风险评估结果。</div>
        </div>
        <div class="panel"><h3>评分分布</h3><div ref="ratingRef" class="chart"></div></div>
      </div>

      <div class="panel">
        <h3>月度评论趋势</h3>
        <div v-if="(data.trend || []).length" ref="trendRef" class="chart chart-tall"></div>
        <div v-else class="dim empty-note">该商品没有月度趋势预测数据（仅评论量足够的商品会生成）。</div>
      </div>

      <div class="panel">
        <h3>代表评论（按有用票数排序）</h3>
        <table v-if="(data.reviews || []).length">
          <thead><tr><th>用户</th><th>评分</th><th>日期</th><th>有用票</th><th>验证购买</th><th>标题</th><th>内容摘要</th></tr></thead>
          <tbody>
            <tr v-for="(r, i) in data.reviews" :key="i">
              <td class="mono">{{ (r.user_id || '').slice(0, 12) }}</td>
              <td>{{ r.rating }}</td>
              <td>{{ r.review_date }}</td>
              <td>{{ r.helpful_vote }}</td>
              <td>{{ r.verified_purchase }}</td>
              <td>{{ r.title }}</td>
              <td class="dim">{{ r.text_preview }}</td>
            </tr>
          </tbody>
        </table>
        <div class="dim" v-else>暂无评论数据。</div>
      </div>
    </template>
  </div>
</template>

<script setup>
import { ref, onMounted, nextTick, watch } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import * as echarts from 'echarts'
import api from '../api.js'
import { riskText } from '../labels.js'

const route = useRoute(); const router = useRouter()
const keyword = ref('')
const suggestions = ref([])
const quickPicks = ref([])
const data = ref(null)
const error = ref('')
const ratingRef = ref(null); const trendRef = ref(null)
let charts = []
let timer = null

const fmt = (v) => { const n = Number(v); return Number.isFinite(n) ? n.toFixed(4) : '-' }
const num = (v) => { const n = Number(v); return Number.isFinite(n) ? n : 0 }
const arr = (d) => Array.isArray(d) ? d : []

function dispose() { charts.forEach(c => { try { c.dispose() } catch (e) { /* ignore */ } }); charts = [] }

function onInput() {
  const raw = keyword.value.trim()
  if (!raw) { suggestions.value = []; return }
  if (/^B0[A-Z0-9]{8}$/i.test(raw)) { suggestions.value = []; loadByAsin(raw.toUpperCase()); return }
  clearTimeout(timer)
  timer = setTimeout(async () => {
    try { const res = await api.searchProducts(raw, 8); suggestions.value = (res && res.items) || [] }
    catch (e) { suggestions.value = [] }
  }, 350)
}

function choose(p) {
  keyword.value = p.parent_asin
  suggestions.value = []
  loadByAsin(p.parent_asin)
}

function loadCurrent() {
  const raw = keyword.value.trim().toUpperCase()
  if (!raw) return
  suggestions.value = []
  loadByAsin(raw)
}

async function loadByAsin(asin) {
  error.value = ''
  try {
    data.value = await api.productDetail(asin)
    keyword.value = asin
    if (route.query.asin !== asin) router.replace({ path: '/product', query: { asin } })
    await nextTick()
    render()
  } catch (e) {
    error.value = e.message || String(e)
    data.value = null
  }
}

function render() {
  dispose()
  if (!data.value) return
  const axis = { color: '#5a6785' }
  const split = { lineStyle: { color: '#e6eaf2' } }
  if (ratingRef.value) {
    const rows = data.value.rating_dist || []
    const ratings = ['1', '2', '3', '4', '5']
    const counts = ratings.map(r => num((rows.find(x => String(x.rating) === r) || {}).cnt))
    const c = echarts.init(ratingRef.value)
    c.setOption({
      backgroundColor: 'transparent',
      tooltip: { trigger: 'axis' },
      grid: { left: 50, right: 20, top: 25, bottom: 30 },
      xAxis: { type: 'category', data: ratings.map(r => r + ' 星'), axisLabel: axis },
      yAxis: { type: 'value', axisLabel: axis, splitLine: split },
      series: [{ type: 'bar', data: counts, itemStyle: { color: '#4f5df0', borderRadius: [4, 4, 0, 0] } }]
    })
    charts.push(c)
  }
  if ((data.value.trend || []).length && trendRef.value) {
    const rows = data.value.trend || []
    const months = rows.map(r => r.target_month)
    const c = echarts.init(trendRef.value)
    c.setOption({
      backgroundColor: 'transparent',
      tooltip: { trigger: 'axis' },
      legend: { bottom: 0, data: ['实际评论数', '线性回归预测'], textStyle: axis },
      grid: { left: 55, right: 25, top: 25, bottom: 45 },
      xAxis: { type: 'category', data: months, axisLabel: axis },
      yAxis: { type: 'value', axisLabel: axis, splitLine: split },
      series: [
        { name: '实际评论数', type: 'line', smooth: true, data: rows.map(r => num(r.actual_review_count)), itemStyle: { color: '#4f5df0' } },
        { name: '线性回归预测', type: 'line', smooth: true, lineStyle: { type: 'dashed' }, data: rows.map(r => num(r.predicted_linear)), itemStyle: { color: '#f59e0b' } }
      ]
    })
    charts.push(c)
  }
}

watch(() => route.query.asin, (v) => {
  if (v && String(v).toUpperCase() !== (data.value && data.value.asin)) loadByAsin(String(v).toUpperCase())
})

onMounted(async () => {
  const asin = route.query.asin
  if (asin) { loadByAsin(String(asin).toUpperCase()); return }
  try {
    const [top, risk] = await Promise.all([
      api.statsTopProducts().catch(() => []),
      api.riskTop().catch(() => [])
    ])
    const list = []; const seen = new Set()
    const push = (r) => {
      const a = r && r.parent_asin
      if (a && !seen.has(a)) { seen.add(a); list.push({ parent_asin: a, product_title: r.product_title || a }) }
    }
    arr(top).slice(0, 4).forEach(push)
    arr(risk).slice(0, 4).forEach(push)
    quickPicks.value = list.slice(0, 6)
    if (list.length) await loadByAsin(list[0].parent_asin)
  } catch (e) { error.value = e.message || String(e) }
})
</script>

<style scoped>
.page-head { display: flex; align-items: center; justify-content: space-between; gap: 20px; flex-wrap: wrap; }
.search-box { display: flex; gap: 10px; min-width: 380px; flex: 1; max-width: 560px; }
.ask-input { flex: 1; padding: 10px 12px; border: 1px solid var(--border, #d0d7de); border-radius: 8px; font-size: 14px; }
.suggest { border: 1px solid var(--border, #d0d7de); border-radius: 8px; margin: 6px 0 10px; max-height: 220px; overflow: auto; background: #fff; }
.sug-item { padding: 8px 10px; cursor: pointer; font-size: 12.5px; border-bottom: 1px solid #eef1f4; display: flex; gap: 8px; }
.sug-item:hover { background: #f6f8fa; }
.sug-title { color: var(--text-2); overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.meta-grid { display: grid; grid-template-columns: repeat(3, 1fr); gap: 8px 18px; font-size: 13px; }
.meta-grid > div { display: flex; gap: 8px; align-items: baseline; }
.row2 { display: grid; grid-template-columns: 1fr 1fr; gap: 14px; }
.risk-line { display: flex; gap: 12px; align-items: center; flex-wrap: wrap; font-size: 13px; margin-bottom: 10px; }
.metrics-list { display: grid; grid-template-columns: 1fr 1fr; gap: 6px 14px; font-size: 12.5px; }
.metrics-list > div { display: flex; gap: 8px; }
.risk-reason { margin-top: 10px; line-height: 1.7; word-break: break-all; }
.link-row { margin-top: 10px; }
.link-row a { text-decoration: none; }
.chart { height: 260px; }
.chart-tall { height: 320px; }
.empty-note { padding: 24px 0; text-align: center; }
.small { font-size: 12px; }
.err { color: #b91c1c; }
@media (max-width: 900px) { .row2 { grid-template-columns: 1fr; } .meta-grid { grid-template-columns: 1fr 1fr; } }
.quick-row { display: flex; align-items: center; gap: 8px; flex-wrap: wrap; margin: 8px 0 4px; }
.chip { padding: 4px 10px; border: 1px solid var(--border, #d0d7de); border-radius: 999px; font-size: 12px; cursor: pointer; color: #57606a; background: #fff; }
.chip:hover { background: #f6f8fa; }
</style>
