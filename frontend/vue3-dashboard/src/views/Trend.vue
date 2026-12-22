<template>
  <div>
    <h2>商品趋势预测</h2>
    <p class="hint">
      预测商品的<strong>月度评论数</strong>（不是销量）。选品规则：评论≥100 条、跨度≥24 个月、活跃月≥12 的
      <strong>{{ productCount }} 个商品</strong>（不是随便选——评论太少没法建模）。按时间先后 7:3 划分训练/测试
    </p>
    <div class="row">
      <div class="panel">
        <h3>模型性能（真实测试集）</h3>
        <div class="metric-cards">
          <div class="stat-card"><div class="stat-label">线性回归 MAE</div><div class="stat-value">{{ fmt(m.mae_linear) }}</div></div>
          <div class="stat-card"><div class="stat-label">线性回归 MAPE</div><div class="stat-value">{{ fmt(m.mape_linear) }}%</div></div>
          <div class="stat-card"><div class="stat-label">随机森林 MAE</div><div class="stat-value">{{ fmt(m.mae_rf) }}</div></div>
          <div class="stat-card"><div class="stat-label">随机森林 MAPE</div><div class="stat-value">{{ fmt(m.mape_rf) }}%</div></div>
        </div>
        <div ref="cmpRef" class="chart"></div>
      </div>
      <div class="panel">
        <h3>商品趋势
          <select v-model="asin" @change="loadSeries">
            <option v-for="p in products" :key="p.parent_asin" :value="p.parent_asin">
              {{ p.product_title || p.parent_asin }}
            </option>
          </select>
        </h3>
        <div class="dim pname-line">{{ currentTitle }}</div>
        <div ref="fcRef" class="chart"></div>
        <p v-if="futureNote" class="dim" style="margin-top:6px">{{ futureNote }}</p>
      </div>
    </div>
  </div>
</template>

<script setup>
import { ref, onMounted, nextTick, computed } from 'vue'
import * as echarts from 'echarts'
import api from '../api.js'

const products = ref([]); const asin = ref('')
const currentTitle = ref('')
const m = ref({ mae_linear: '-', rmse_linear: '-', mape_linear: '-', mae_rf: '-', rmse_rf: '-', mape_rf: '-' })
const cmpRef = ref(null); const fcRef = ref(null)
const fmt = (v) => { const n = Number(v); return Number.isFinite(n) ? n.toFixed(3) : v }
const arr = (d) => Array.isArray(d) ? d : []
let fcChart
const productCount = computed(() => products.value.length)
const futureNote = ref('')

async function loadSeries() {
  const all = arr(await api.trendSeries(asin.value))
  if (all.length) currentTitle.value = all[0].product_title || asin.value
  // 历史测试与未来预测分开；未来 actual 为 null 不能画成 0
  const rows = all.filter(r => !r.prediction_type || r.prediction_type === 'historical_test')
  const future = all.filter(r => r.prediction_type === 'future_forecast')
  await nextTick()
  if (!fcRef.value) return
  fcChart = fcChart || echarts.init(fcRef.value)
  fcChart.setOption({
    backgroundColor: 'transparent',
    legend: { data: ['实际值', '线性回归', '随机森林'], textStyle: { color: '#5a6785' }, top: 0 },
    grid: { left: 45, right: 20, top: 36, bottom: 30 },
    xAxis: { type: 'category', data: rows.map(r => r.target_month), axisLabel: { color: '#5a6785', rotate: 45 } },
    yAxis: { type: 'value', axisLabel: { color: '#5a6785' }, splitLine: { lineStyle: { color: '#e6eaf2' } } },
    series: [
      { name: '实际值', type: 'line', data: rows.map(r => r.actual_review_count == null ? null : Number(r.actual_review_count)), itemStyle: { color: '#4f5df0' } },
      { name: '线性回归', type: 'line', lineStyle: { type: 'dashed' }, data: rows.map(r => Number(r.predicted_linear)), itemStyle: { color: '#f59e0b' } },
      { name: '随机森林', type: 'line', lineStyle: { type: 'dashed' }, data: rows.map(r => Number(r.predicted_random_forest)), itemStyle: { color: '#10b981' } }
    ]
  }, true)
  futureNote.value = future.length
    ? `下一月预测 ${future.length} 条：${future.map(f => f.target_month + ' → ' + f.predicted_random_forest).slice(0, 3).join('，')}${future.length > 3 ? ' …' : ''}`
    : ''
}

onMounted(async () => {
  m.value = await api.trendMetrics()
  products.value = arr(await api.trendTopProducts())
  if (products.value.length) {
    asin.value = products.value[0].parent_asin
    loadSeries()
  }
  await nextTick()
  if (cmpRef.value) {
    echarts.init(cmpRef.value).setOption({
      backgroundColor: 'transparent',
      legend: { textStyle: { color: '#5a6785' } },
      xAxis: { type: 'category', data: ['MAE', 'RMSE'], axisLabel: { color: '#5a6785' } },
      yAxis: { type: 'value', axisLabel: { color: '#5a6785' }, splitLine: { lineStyle: { color: '#e6eaf2' } } },
      series: [
        { name: '线性回归', type: 'bar', data: [Number(m.value.mae_linear), Number(m.value.rmse_linear)], itemStyle: { color: '#4f5df0', borderRadius: [6, 6, 0, 0] }, barWidth: 36 },
        { name: '随机森林', type: 'bar', data: [Number(m.value.mae_rf), Number(m.value.rmse_rf)], itemStyle: { color: '#10b981', borderRadius: [6, 6, 0, 0] }, barWidth: 36 }
      ]
    })
  }
})
</script>

<style scoped>
.row { display: grid; grid-template-columns: 1fr 1fr; gap: 14px; }
.chart { height: 280px; }
.metric-cards { display: grid; grid-template-columns: repeat(4, 1fr); gap: 8px; margin-bottom: 12px; }
.stat-card { background: var(--panel-2); border-radius: 10px; padding: 10px 12px; }
.stat-label { color: var(--text-3); font-size: 11px; margin-bottom: 4px; }
.stat-value { font-size: 18px; font-weight: 750; color: var(--brand); font-family: var(--mono); }
.pname-line { margin-bottom: 8px; font-weight: 550; }
</style>
