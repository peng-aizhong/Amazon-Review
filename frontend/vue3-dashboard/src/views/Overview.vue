<template>
  <div>
    <div class="page-head">
      <h2>系统总览</h2>
      <a class="btn-primary export-btn" href="/api/report/markdown">导出分析报告</a>
    </div>
    <div class="cards">
      <div class="card"><div class="num">{{ ov.total_reviews }}</div><div class="lbl">评论总量</div></div>
      <div class="card"><div class="num">{{ ov.total_products }}</div><div class="lbl">商品数量</div></div>
      <div class="card"><div class="num">{{ ov.total_users }}</div><div class="lbl">用户数量</div></div>
      <div class="card warn"><div class="num">{{ ov.anomaly_total }}</div><div class="lbl">异常评论</div></div>
      <div class="card warn"><div class="num">{{ ov.dup_total }}</div><div class="lbl">近重复评论对</div></div>
      <div class="card warn"><div class="num">{{ ov.risk_high }}</div><div class="lbl">高风险商品</div></div>
    </div>
    <div class="row">
      <div class="panel"><h3>商品风险等级分布</h3><div ref="pieRef" class="chart"></div></div>
      <div class="panel"><h3>异常评论等级分布</h3><div ref="anomalyRef" class="chart"></div></div>
      <div class="panel"><h3>年度评论趋势</h3><div ref="lineRef" class="chart"></div></div>
    </div>
    <div class="row row2">
      <div class="panel"><h3>评分档位分布</h3><div ref="ratingRef" class="chart"></div></div>
      <div class="panel"><h3>异常原因 Top 5</h3><div ref="reasonRef" class="chart"></div></div>
      <div class="panel">
        <h3>高风险商品 Top 5</h3>
        <div class="top-list">
          <div class="top-item" v-for="(r, i) in topRisk" :key="r.parent_asin">
            <span class="rank" :class="'r' + (i + 1)">{{ i + 1 }}</span>
            <div class="top-main">
              <div class="top-title" :title="r.product_title">{{ r.product_title }}</div>
              <div class="top-meta">{{ r.parent_asin }} · 评论 {{ r.review_count }} 条</div>
            </div>
            <span class="score">{{ fmtScore(r.product_risk_score) }}</span>
          </div>
          <div v-if="!topRisk.length" class="dim empty">加载中…</div>
        </div>
      </div>
    </div>
  </div>
</template>

<script setup>
import { ref, onMounted, nextTick } from 'vue'
import * as echarts from 'echarts'
import api from '../api.js'
import { riskText, anomalyLevel, reasonText, bucketText } from '../labels.js'

const ov = ref({ total_reviews: '-', total_products: '-', total_users: '-', anomaly_total: '-', dup_total: '-', risk_high: '-' })
const pieRef = ref(null); const anomalyRef = ref(null); const lineRef = ref(null)
const ratingRef = ref(null); const reasonRef = ref(null)
const topRisk = ref([])
const fmtScore = v => Number(v || 0).toFixed(4)

function parseArr(d, key) {
  if (!d) return []
  if (Array.isArray(d[key])) return d[key]
  if (typeof d[key] === 'string') { try { return JSON.parse(d[key]) } catch { return [] } }
  return []
}

onMounted(async () => {
  try {
    const d = await api.overview()
    ov.value = d
    await nextTick()
    if (pieRef.value) {
      const dist = parseArr(d, 'risk_dist')
      echarts.init(pieRef.value).setOption({
        backgroundColor: 'transparent',
        legend: { bottom: 0, textStyle: { color: '#5a6785' } },
        series: [{
          type: 'pie', radius: ['38%', '58%'], center: ['50%', '46%'],
          data: dist.map(r => ({ name: riskText(r.risk_level), value: Number(r.cnt) })),
          label: { color: '#5a6785' },
          itemStyle: { borderRadius: 6, borderColor: '#fff', borderWidth: 2 }
        }]
      })
    }
    if (anomalyRef.value) {
      const dist = parseArr(d, 'anomaly_dist')
      const color = { high: '#ef4444', medium: '#f59e0b', low: '#3b82f6', normal: '#22c55e' }
      echarts.init(anomalyRef.value).setOption({
        backgroundColor: 'transparent',
        legend: { bottom: 0, textStyle: { color: '#5a6785' } },
        series: [{
          type: 'pie', radius: ['38%', '58%'], center: ['50%', '46%'],
          data: dist.map(r => ({
            name: anomalyLevel[r.anomaly_level] || r.anomaly_level,
            value: Number(r.cnt),
            itemStyle: { color: color[r.anomaly_level] || '#94a3b8' }
          })),
          label: { color: '#5a6785' },
          itemStyle: { borderRadius: 6, borderColor: '#fff', borderWidth: 2 }
        }]
      })
    }
    if (lineRef.value) {
      const yearly = parseArr(d, 'yearly')
      echarts.init(lineRef.value).setOption({
        backgroundColor: 'transparent',
        grid: { left: 55, right: 20, top: 30, bottom: 30 },
        xAxis: { type: 'category', data: yearly.map(r => r.period), axisLabel: { color: '#5a6785' } },
        yAxis: { type: 'value', axisLabel: { color: '#5a6785' }, splitLine: { lineStyle: { color: '#e6eaf2' } } },
        tooltip: { trigger: 'axis' },
        series: [{ type: 'line', smooth: true, data: yearly.map(r => Number(r.review_count)), itemStyle: { color: '#4f5df0' }, areaStyle: { color: 'rgba(79,93,240,0.08)' } }]
      })
    }
    const [ratingRows, reasonRows, topRows] = await Promise.all([
      api.statsRating().catch(() => []),
      api.anomalyReasons().catch(() => []),
      api.riskTop().catch(() => [])
    ])
    const ratingOrder = ['low', 'mid', 'high']
    const ratingColor = { low: '#ef4444', mid: '#f59e0b', high: '#22c55e' }
    const ratings = ratingOrder.map(k => (Array.isArray(ratingRows) ? ratingRows : []).find(x => x.rating_bucket === k)).filter(Boolean)
    if (ratingRef.value && ratings.length) {
      echarts.init(ratingRef.value).setOption({
        backgroundColor: 'transparent',
        grid: { left: 60, right: 24, top: 34, bottom: 34 },
        tooltip: { trigger: 'axis', axisPointer: { type: 'shadow' }, formatter: p => `${p[0].name}<br/>评论数：${Number(p[0].value).toLocaleString()}` },
        xAxis: { type: 'category', data: ratings.map(r => bucketText(r.rating_bucket)), axisLabel: { color: '#5a6785' } },
        yAxis: { type: 'value', axisLabel: { color: '#5a6785' }, splitLine: { lineStyle: { color: '#e6eaf2' } } },
        series: [{
          type: 'bar', barWidth: '42%',
          data: ratings.map(r => ({ value: Number(r.review_count), itemStyle: { color: ratingColor[r.rating_bucket], borderRadius: [6, 6, 0, 0] } })),
          label: { show: true, position: 'top', color: '#5a6785', fontSize: 11, formatter: p => Number(p.value).toLocaleString() }
        }]
      })
    }
    const reasons = (Array.isArray(reasonRows) ? reasonRows : []).slice(0, 5).reverse()
    if (reasonRef.value && reasons.length) {
      echarts.init(reasonRef.value).setOption({
        backgroundColor: 'transparent',
        grid: { left: 120, right: 48, top: 16, bottom: 26 },
        tooltip: { trigger: 'axis', axisPointer: { type: 'shadow' } },
        xAxis: { type: 'value', axisLabel: { color: '#5a6785' }, splitLine: { lineStyle: { color: '#e6eaf2' } } },
        yAxis: { type: 'category', data: reasons.map(r => reasonText(r.reason)), axisLabel: { color: '#5a6785', fontSize: 11 } },
        series: [{
          type: 'bar', barWidth: '48%',
          data: reasons.map(r => Number(r.cnt)),
          itemStyle: { color: '#f97316', borderRadius: [0, 6, 6, 0] },
          label: { show: true, position: 'right', color: '#5a6785', fontSize: 11, formatter: p => Number(p.value).toLocaleString() }
        }]
      })
    }
    topRisk.value = (Array.isArray(topRows) ? topRows : []).slice(0, 5)
  } catch (e) { console.error(e) }
})
</script>

<style scoped>
.cards { display: grid; grid-template-columns: repeat(auto-fit, minmax(140px, 1fr)); gap: 12px; margin: 12px 0 16px; }
.card { background: var(--panel); border: 1px solid var(--border); border-radius: 12px; padding: 14px 12px; text-align: center; box-shadow: var(--shadow); position: relative; overflow: hidden; }
.card::after { content: ""; position: absolute; left: 0; right: 0; bottom: 0; height: 3px; background: var(--grad); }
.card.warn::after { background: linear-gradient(90deg, #f59e0b, #ef4444); }
.card .num { font-size: 22px; font-weight: 800; color: var(--brand); font-family: var(--mono); }
.card.warn .num { color: #d97706; }
.card .lbl { font-size: 11.5px; color: var(--text-2); margin-top: 5px; }
.row { display: grid; grid-template-columns: repeat(3, minmax(0, 1fr)); gap: 14px; }
.row2 { margin-top: 14px; }
@media (max-width: 1100px) { .row { grid-template-columns: 1fr; } }
.chart { height: 310px; }
.page-head { display: flex; align-items: center; justify-content: space-between; }
.export-btn { text-decoration: none; display: inline-block; font-size: 13px; padding: 8px 16px; }

.top-list { height: 310px; display: flex; flex-direction: column; justify-content: space-between; gap: 8px; overflow: hidden; }
.top-item { display: flex; align-items: center; gap: 10px; padding: 8px 10px; border: 1px solid var(--border); border-radius: 10px; background: var(--panel); min-height: 54px; }
.rank { width: 24px; height: 24px; line-height: 24px; text-align: center; border-radius: 8px; font-size: 12px; font-weight: 800; color: #fff; background: #94a3b8; flex: none; }
.rank.r1 { background: #ef4444; } .rank.r2 { background: #f97316; } .rank.r3 { background: #f59e0b; }
.top-main { flex: 1; min-width: 0; }
.top-title { font-size: 12.5px; font-weight: 600; color: var(--text); white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
.top-meta { font-size: 11px; color: var(--text-2); margin-top: 3px; }
.score { font-family: var(--mono); font-size: 15px; font-weight: 800; color: #dc2626; flex: none; }
.empty { text-align: center; padding: 30px 0; }
@media (max-width: 1100px) { .row { grid-template-columns: 1fr; } .chart { height: 260px; } .top-list { height: auto; } }
</style>
