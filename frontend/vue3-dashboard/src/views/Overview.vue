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
      <div class="panel"><h3>年度评论趋势</h3><div ref="lineRef" class="chart"></div></div>
    </div>
  </div>
</template>

<script setup>
import { ref, onMounted, nextTick } from 'vue'
import * as echarts from 'echarts'
import api from '../api.js'
import { riskText } from '../labels.js'

const ov = ref({ total_reviews: '-', total_products: '-', total_users: '-', anomaly_total: '-', dup_total: '-', risk_high: '-' })
const pieRef = ref(null); const lineRef = ref(null)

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
          type: 'pie', radius: ['45%', '70%'],
          data: dist.map(r => ({ name: riskText(r.risk_level), value: Number(r.cnt) })),
          label: { color: '#5a6785' },
          itemStyle: { borderRadius: 6, borderColor: '#fff', borderWidth: 2 }
        }]
      })
    }
    if (lineRef.value) {
      const yearly = parseArr(d, 'yearly')
      echarts.init(lineRef.value).setOption({
        backgroundColor: 'transparent',
        grid: { left: 50, right: 20, top: 30, bottom: 30 },
        xAxis: { type: 'category', data: yearly.map(r => r.period), axisLabel: { color: '#5a6785' } },
        yAxis: { type: 'value', axisLabel: { color: '#5a6785' }, splitLine: { lineStyle: { color: '#e6eaf2' } } },
        series: [{ type: 'line', smooth: true, data: yearly.map(r => Number(r.review_count)), itemStyle: { color: '#4f5df0' }, areaStyle: { color: 'rgba(79,93,240,0.08)' } }]
      })
    }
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
.row { display: grid; grid-template-columns: 1fr 1fr; gap: 14px; }
.chart { height: 260px; }
.page-head { display: flex; align-items: center; justify-content: space-between; }
.export-btn { text-decoration: none; display: inline-block; font-size: 13px; padding: 8px 16px; }
</style>
