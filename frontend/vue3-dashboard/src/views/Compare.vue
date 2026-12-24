<template>
  <div>
    <h2>商品对比分析</h2>
    <p class="dim">选择两个商品，对比基础信息、风险指标、聚类归属、评分分布和月度评论趋势。</p>

    <div class="panel">
      <div class="pickers">
        <div class="picker">
          <div class="picker-title"><span class="tag low">商品 A</span></div>
          <input v-model="q1" class="ask-input" placeholder="输入商品名称搜索，或直接粘贴 ASIN，如 B09XXJ5XNG"
                 @input="onInput(1)" />
          <div class="suggest" v-if="sug1.length">
            <div v-for="p in sug1" :key="p.parent_asin" class="sug-item" @click="select(1, p)">
              <span class="mono">{{ p.parent_asin }}</span>
              <span class="sug-title">{{ p.product_title }}</span>
            </div>
          </div>
          <div class="picked" v-if="sel1">
            已选：<span class="mono">{{ sel1.parent_asin }}</span>
            <span class="dim">{{ sel1.product_title }}</span>
            <span class="link" @click="clear(1)">更换</span>
          </div>
        </div>

        <div class="picker">
          <div class="picker-title"><span class="tag medium">商品 B</span></div>
          <input v-model="q2" class="ask-input" placeholder="输入商品名称搜索，或直接粘贴 ASIN"
                 @input="onInput(2)" />
          <div class="suggest" v-if="sug2.length">
            <div v-for="p in sug2" :key="p.parent_asin" class="sug-item" @click="select(2, p)">
              <span class="mono">{{ p.parent_asin }}</span>
              <span class="sug-title">{{ p.product_title }}</span>
            </div>
          </div>
          <div class="picked" v-if="sel2">
            已选：<span class="mono">{{ sel2.parent_asin }}</span>
            <span class="dim">{{ sel2.product_title }}</span>
            <span class="link" @click="clear(2)">更换</span>
          </div>
        </div>
      </div>

      <div class="actions">
        <button class="btn-primary" :disabled="loading || !sel1 || !sel2" @click="runCompare">
          {{ loading ? '对比中…' : '开始对比' }}
        </button>
        <span class="dim small" v-if="!sel1 || !sel2">请先分别选择两个商品</span>
      </div>
      <p class="err" v-if="error">{{ error }}</p>
    </div>

    <template v-if="data">
      <div class="row2">
        <div class="panel prod-panel" v-for="side in [1, 2]" :key="side">
          <h3>
            <span class="tag" :class="side === 1 ? 'low' : 'medium'">{{ side === 1 ? '商品 A' : '商品 B' }}</span>
            <span class="mono title-asin">{{ side === 1 ? data.asin1 : data.asin2 }}</span>
          </h3>
          <div class="prod-title-sm">{{ product(side).title || product(side).product_title || '-' }}</div>
          <div class="meta-grid">
            <div><span class="dim">分类</span><span>{{ product(side).main_category || '-' }}</span></div>
            <div><span class="dim">品牌</span><span>{{ product(side).store || '-' }}</span></div>
            <div><span class="dim">价格</span><span>{{ product(side).price || '未标注' }}</span></div>
            <div><span class="dim">平均评分</span><span>{{ product(side).average_rating || '-' }}</span></div>
            <div><span class="dim">评分数量</span><span>{{ product(side).rating_number || '-' }}</span></div>
            <div><span class="dim">聚类标签</span><span>{{ cluster(side).cluster_label || '未纳入聚类' }}</span></div>
          </div>
          <div class="risk-block" v-if="risk(side).risk_level">
            <div class="risk-line">
              <span class="tag" :class="riskLevelClass(risk(side).risk_level)">{{ riskText(risk(side).risk_level) }}</span>
              <span>综合风险分 <strong>{{ fmt(risk(side).product_risk_score) }}</strong></span>
              <span class="dim">评论数 {{ risk(side).review_count }}</span>
            </div>
            <div class="dim small risk-reason" v-if="risk(side).risk_reason">风险原因：{{ risk(side).risk_reason }}</div>
          </div>
          <div class="dim small" v-else>该商品没有风险评估记录（可能评论数不足）。</div>
        </div>
      </div>

      <div class="row2">
        <div class="panel"><h3>多维风险对比</h3><div ref="radarRef" class="chart"></div></div>
        <div class="panel"><h3>评分分布对比</h3><div ref="barRef" class="chart"></div></div>
      </div>

      <div class="panel">
        <h3>月度评论趋势对比</h3>
        <div v-if="hasTrend" ref="trendRef" class="chart chart-tall"></div>
        <div v-else class="dim empty-note">两个商品都没有月度趋势预测数据（该实验只为评论数量足够的商品生成月度序列）。</div>
      </div>
    </template>
  </div>
</template>

<script setup>
import { ref, nextTick, onUnmounted } from 'vue'
import * as echarts from 'echarts'
import api from '../api.js'
import { riskText } from '../labels.js'

const q1 = ref(''); const q2 = ref('')
const sug1 = ref([]); const sug2 = ref([])
const sel1 = ref(null); const sel2 = ref(null)
const loading = ref(false); const error = ref('')
const data = ref(null)
const radarRef = ref(null); const barRef = ref(null); const trendRef = ref(null)
let charts = []
let timers = { 1: null, 2: null }

const num = (v) => { const n = Number(v); return Number.isFinite(n) ? n : 0 }
const fmt = (v) => { const n = Number(v); return Number.isFinite(n) ? n.toFixed(4) : '-' }
const riskLevelClass = (lv) => ({ high: 'high', medium: 'medium', low: 'low' }[lv] || 'normal')

function product(side) { return (side === 1 ? data.value.product1 : data.value.product2) || {} }
function risk(side) { return (side === 1 ? data.value.risk1 : data.value.risk2) || {} }
function cluster(side) { return (side === 1 ? data.value.cluster1 : data.value.cluster2) || {} }
function dist(side) { return (side === 1 ? data.value.rating_dist1 : data.value.rating_dist2) || [] }
function trend(side) { return (side === 1 ? data.value.trend1 : data.value.trend2) || [] }
const hasTrend = () => (data.value && (trend(1).length > 0 || trend(2).length > 0))

function clear(side) {
  if (side === 1) { sel1.value = null; q1.value = ''; sug1.value = [] }
  else { sel2.value = null; q2.value = ''; sug2.value = [] }
}

function onInput(side) {
  const raw = (side === 1 ? q1.value : q2.value).trim()
  const setSug = (arr) => (side === 1 ? (sug1.value = arr) : (sug2.value = arr))
  if (!raw) { setSug([]); return }
  if (/^B0[A-Z0-9]{8}$/i.test(raw)) {
    const p = { parent_asin: raw.toUpperCase(), product_title: '直接输入的 ASIN' }
    select(side, p)
    return
  }
  clearTimeout(timers[side])
  timers[side] = setTimeout(async () => {
    try {
      const res = await api.searchProducts(raw, 8)
      setSug((res && res.items) || [])
    } catch (e) { setSug([]) }
  }, 350)
}

function select(side, p) {
  if (side === 1) { sel1.value = p; q1.value = p.parent_asin; sug1.value = [] }
  else { sel2.value = p; q2.value = p.parent_asin; sug2.value = [] }
}

async function runCompare() {
  if (!sel1.value || !sel2.value) return
  if (sel1.value.parent_asin === sel2.value.parent_asin) {
    error.value = '请选择两个不同的商品'
    return
  }
  loading.value = true; error.value = ''
  try {
    data.value = await api.compare(sel1.value.parent_asin, sel2.value.parent_asin)
    await nextTick()
    render()
  } catch (e) {
    error.value = e.message || String(e)
  } finally {
    loading.value = false
  }
}

function disposeCharts() {
  charts.forEach(c => { try { c.dispose() } catch (e) { /* ignore */ } })
  charts = []
}

function render() {
  disposeCharts()
  if (!data.value) return
  const c1 = '#4f5df0'; const c2 = '#f59e0b'
  const axis = { color: '#5a6785' }
  const split = { lineStyle: { color: '#e6eaf2' } }

  if (radarRef.value) {
    const r1 = risk(1); const r2 = risk(2)
    const dims = [
      ['低评分率', 'low_rating_ratio'], ['异常评论比例', 'anomaly_ratio'], ['重复评论比例', 'duplicate_ratio'],
      ['风险用户比例', 'user_risk_ratio'], ['评论突增分', 'burst_score']
    ]
    const vals1 = dims.map(d => num(r1[d[1]])); const vals2 = dims.map(d => num(r2[d[1]]))
    const maxVal = Math.max(1, ...vals1, ...vals2)
    const radar = echarts.init(radarRef.value)
    radar.setOption({
      backgroundColor: 'transparent',
      legend: { bottom: 0, data: ['商品 A', '商品 B'], textStyle: axis },
      radar: {
        indicator: dims.map(d => ({ name: d[0], max: maxVal })),
        axisName: axis, splitLine: { lineStyle: { color: '#e6eaf2' } },
        splitArea: { areaStyle: { color: ['rgba(255,255,255,0)', 'rgba(230,234,242,0.25)'] } }
      },
      series: [{
        type: 'radar',
        data: [
          { value: vals1, name: '商品 A', itemStyle: { color: c1 }, areaStyle: { color: 'rgba(79,93,240,0.18)' } },
          { value: vals2, name: '商品 B', itemStyle: { color: c2 }, areaStyle: { color: 'rgba(245,158,11,0.18)' } }
        ]
      }]
    })
    charts.push(radar)
  }

  if (barRef.value) {
    const ratings = ['1', '2', '3', '4', '5']
    const toCounts = (rows) => ratings.map(r => num((rows.find(x => String(x.rating) === r) || {}).cnt))
    const bar = echarts.init(barRef.value)
    bar.setOption({
      backgroundColor: 'transparent',
      tooltip: { trigger: 'axis' },
      legend: { bottom: 0, data: ['商品 A', '商品 B'], textStyle: axis },
      grid: { left: 50, right: 20, top: 30, bottom: 40 },
      xAxis: { type: 'category', data: ratings.map(r => r + ' 星'), axisLabel: axis },
      yAxis: { type: 'value', axisLabel: axis, splitLine: split },
      series: [
        { name: '商品 A', type: 'bar', data: toCounts(dist(1)), itemStyle: { color: c1, borderRadius: [4, 4, 0, 0] } },
        { name: '商品 B', type: 'bar', data: toCounts(dist(2)), itemStyle: { color: c2, borderRadius: [4, 4, 0, 0] } }
      ]
    })
    charts.push(bar)
  }

  if (hasTrend() && trendRef.value) {
    const months = Array.from(new Set([...trend(1), ...trend(2)].map(r => r.target_month))).sort()
    const pick = (rows, key) => months.map(m => {
      const hit = rows.find(r => r.target_month === m)
      return hit ? num(hit[key]) : null
    })
    const trendChart = echarts.init(trendRef.value)
    trendChart.setOption({
      backgroundColor: 'transparent',
      tooltip: { trigger: 'axis' },
      legend: { bottom: 0, data: ['A 实际', 'A 线性预测', 'B 实际', 'B 线性预测'], textStyle: axis },
      grid: { left: 55, right: 25, top: 30, bottom: 45 },
      xAxis: { type: 'category', data: months, axisLabel: axis },
      yAxis: { type: 'value', axisLabel: axis, splitLine: split },
      series: [
        { name: 'A 实际', type: 'line', smooth: true, data: pick(trend(1), 'actual_review_count'), itemStyle: { color: c1 } },
        { name: 'A 线性预测', type: 'line', smooth: true, lineStyle: { type: 'dashed' }, data: pick(trend(1), 'predicted_linear'), itemStyle: { color: c1 } },
        { name: 'B 实际', type: 'line', smooth: true, data: pick(trend(2), 'actual_review_count'), itemStyle: { color: c2 } },
        { name: 'B 线性预测', type: 'line', smooth: true, lineStyle: { type: 'dashed' }, data: pick(trend(2), 'predicted_linear'), itemStyle: { color: c2 } }
      ]
    })
    charts.push(trendChart)
  }
}

function onResize() { charts.forEach(c => { try { c.resize() } catch (e) { /* ignore */ } }) }
if (typeof window !== 'undefined') window.addEventListener('resize', onResize)
onUnmounted(() => {
  if (typeof window !== 'undefined') window.removeEventListener('resize', onResize)
  clearTimeout(timers[1]); clearTimeout(timers[2])
  disposeCharts()
})
</script>

<style scoped>
.pickers { display: grid; grid-template-columns: 1fr 1fr; gap: 18px; }
.picker { position: relative; }
.picker-title { margin-bottom: 8px; }
.ask-input { width: 100%; box-sizing: border-box; padding: 10px 12px; border: 1px solid var(--border, #d0d7de); border-radius: 8px; font-size: 14px; }
.suggest { border: 1px solid var(--border, #d0d7de); border-radius: 8px; margin-top: 4px; max-height: 220px; overflow: auto; background: #fff; }
.sug-item { padding: 8px 10px; cursor: pointer; font-size: 12.5px; border-bottom: 1px solid #eef1f4; display: flex; gap: 8px; }
.sug-item:hover { background: #f6f8fa; }
.sug-title { color: var(--text-2); overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.picked { margin-top: 8px; font-size: 12.5px; display: flex; gap: 8px; align-items: center; flex-wrap: wrap; }
.link { color: var(--brand, #4f5df0); cursor: pointer; }
.actions { display: flex; align-items: center; gap: 12px; margin-top: 14px; }
.err { color: #b91c1c; margin-top: 8px; }
.row2 { display: grid; grid-template-columns: 1fr 1fr; gap: 14px; margin-bottom: 14px; }
.prod-panel h3 { display: flex; align-items: center; gap: 8px; }
.title-asin { font-size: 12px; color: var(--text-3); }
.prod-title-sm { font-size: 14px; font-weight: 650; line-height: 1.6; margin-bottom: 10px; }
.meta-grid { display: grid; grid-template-columns: 1fr 1fr; gap: 6px 14px; font-size: 12.5px; }
.meta-grid > div { display: flex; gap: 8px; align-items: baseline; }
.risk-block { margin-top: 12px; padding: 10px 12px; background: #f8f9fc; border-radius: 8px; }
.risk-line { display: flex; gap: 12px; align-items: center; flex-wrap: wrap; font-size: 13px; }
.risk-reason { margin-top: 6px; line-height: 1.6; word-break: break-all; }
.chart { height: 280px; }
.chart-tall { height: 320px; }
.empty-note { padding: 24px 0; text-align: center; }
.small { font-size: 12px; }
@media (max-width: 900px) {
  .pickers, .row2 { grid-template-columns: 1fr; }
}
</style>
