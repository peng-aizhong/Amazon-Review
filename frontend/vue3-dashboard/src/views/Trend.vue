<template>
  <div>
    <div style="display:flex;align-items:center;justify-content:space-between">
      <h2>商品趋势预测</h2>
      <a class="btn-primary" style="text-decoration:none;display:inline-block;padding:8px 14px;font-size:13px"
         href="/api/report/trend.csv">导出趋势预测 CSV</a>
    </div>
    <div class="row">
      <div class="panel">
        <h3>模型性能（真实测试集）</h3>
        <div class="dim small" style="margin-bottom:8px">高活跃月份识别：月评论量 ≥ 5 条为高活跃，预测值 ≥ 5 判为高活跃</div>
        <div class="perf-row">
          <div class="model-head"><span class="model-tag">线性回归</span><span class="model-sub">MAPE {{ fmt(m.mape_linear) }}% · RMSE {{ fmt(m.rmse_linear) }}</span></div>
          <div class="metric-cards four">
            <div class="stat-card"><div class="stat-label">Accuracy</div><div class="stat-value">{{ pct(cls.cls_lr_accuracy) }}</div></div>
            <div class="stat-card"><div class="stat-label">Precision</div><div class="stat-value">{{ pct(cls.cls_lr_precision) }}</div></div>
            <div class="stat-card"><div class="stat-label">Recall</div><div class="stat-value">{{ pct(cls.cls_lr_recall) }}</div></div>
            <div class="stat-card"><div class="stat-label">F1</div><div class="stat-value">{{ pct(cls.cls_lr_f1) }}</div></div>
          </div>
        </div>
        <div class="perf-row">
          <div class="model-head"><span class="model-tag">随机森林</span><span class="model-sub">MAPE {{ fmt(m.mape_rf) }}% · RMSE {{ fmt(m.rmse_rf) }}</span></div>
          <div class="metric-cards four">
            <div class="stat-card"><div class="stat-label">Accuracy</div><div class="stat-value">{{ pct(cls.cls_rf_accuracy) }}</div></div>
            <div class="stat-card"><div class="stat-label">Precision</div><div class="stat-value">{{ pct(cls.cls_rf_precision) }}</div></div>
            <div class="stat-card"><div class="stat-label">Recall</div><div class="stat-value">{{ pct(cls.cls_rf_recall) }}</div></div>
            <div class="stat-card"><div class="stat-label">F1</div><div class="stat-value">{{ pct(cls.cls_rf_f1) }}</div></div>
          </div>
        </div>
        <div class="note-line">准确率、精确率、召回率与 F1 来自高活跃月份判别（共 {{ cls.cls_total ? Number(cls.cls_total).toLocaleString() : '—' }} 个商品-月样本）；回归误差：线性回归 MAE {{ fmt(m.mae_linear) }}、RMSE {{ fmt(m.rmse_linear) }}、MAPE {{ fmt(m.mape_linear) }}%，随机森林 MAE {{ fmt(m.mae_rf) }}、RMSE {{ fmt(m.rmse_rf) }}、MAPE {{ fmt(m.mape_rf) }}%。</div>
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
const m = ref({
  mape_persistence: '-', mape_moving_average: '-', mape_linear: '-', mape_rf: '-',
  mae_persistence: '-', mae_moving_average: '-', mae_linear: '-', mae_rf: '-',
  rmse_persistence: '-', rmse_moving_average: '-', rmse_linear: '-', rmse_rf: '-'
})
const cls = ref({
  cls_lr_accuracy: '', cls_lr_precision: '', cls_lr_recall: '', cls_lr_f1: '',
  cls_rf_accuracy: '', cls_rf_precision: '', cls_rf_recall: '', cls_rf_f1: '', cls_total: ''
})
const cmpRef = ref(null); const fcRef = ref(null)
const fmt = (v) => { const n = Number(v); return Number.isFinite(n) ? n.toFixed(3) : v }
const pct = (v) => { const n = Number(v); return Number.isFinite(n) && v !== '' ? (n * 100).toFixed(2) + '%' : '—' }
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
    legend: { data: ['实际值', '上月值', '三月均值', '线性回归', '随机森林'], textStyle: { color: '#5a6785' }, top: 0 },
    grid: { left: 45, right: 20, top: 36, bottom: 30 },
    xAxis: { type: 'category', data: rows.map(r => r.target_month), axisLabel: { color: '#5a6785', rotate: 45 } },
    yAxis: { type: 'value', axisLabel: { color: '#5a6785' }, splitLine: { lineStyle: { color: '#e6eaf2' } } },
    series: [
      { name: '实际值', type: 'line', data: rows.map(r => r.actual_review_count == null ? null : Number(r.actual_review_count)), itemStyle: { color: '#4f5df0' } },
      { name: '上月值', type: 'line', lineStyle: { type: 'dotted' }, data: rows.map(r => Number(r.predicted_persistence)), itemStyle: { color: '#64748b' } },
      { name: '三月均值', type: 'line', lineStyle: { type: 'dotted' }, data: rows.map(r => Number(r.predicted_moving_average)), itemStyle: { color: '#8b5cf6' } },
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
  try { cls.value = await api.trendClassification() } catch (e) { /* 分类指标非关键 */ }
  products.value = arr(await api.trendTopProducts())
  if (products.value.length) {
    asin.value = products.value[0].parent_asin
    loadSeries()
  }
  await nextTick()
  if (cmpRef.value) {
    const p = (k) => Number(cls.value[k] || 0) * 100
    echarts.init(cmpRef.value).setOption({
      backgroundColor: 'transparent',
      legend: { textStyle: { color: '#5a6785' } },
      tooltip: { trigger: 'axis', axisPointer: { type: 'shadow' }, formatter: ps => ps[0].name + '<br/>' + ps.map(x => x.marker + x.seriesName + '：' + Number(x.value).toFixed(2) + '%').join('<br/>') },
      grid: { left: 48, right: 20, top: 36, bottom: 28 },
      xAxis: { type: 'category', data: ['Accuracy', 'Precision', 'Recall', 'F1'], axisLabel: { color: '#5a6785' } },
      yAxis: { type: 'value', max: 100, axisLabel: { color: '#5a6785', formatter: '{value}%' }, splitLine: { lineStyle: { color: '#e6eaf2' } } },
      series: [
        { name: '线性回归', type: 'bar', data: [p('cls_lr_accuracy'), p('cls_lr_precision'), p('cls_lr_recall'), p('cls_lr_f1')], itemStyle: { color: '#4f5df0', borderRadius: [6, 6, 0, 0] }, barWidth: 26 },
        { name: '随机森林', type: 'bar', data: [p('cls_rf_accuracy'), p('cls_rf_precision'), p('cls_rf_recall'), p('cls_rf_f1')], itemStyle: { color: '#10b981', borderRadius: [6, 6, 0, 0] }, barWidth: 26 }
      ]
    })
  }
})
</script>

<style scoped>
.row { display: grid; grid-template-columns: minmax(0, 1fr) minmax(0, 1fr); gap: 14px; }
.panel { min-width: 0; }
.panel select { max-width: 260px; width: 100%; }
@media (max-width: 1100px) { .row { grid-template-columns: 1fr; } }
.chart { height: 280px; }
.perf-row { margin-bottom: 8px; }
.model-head { display: flex; align-items: center; gap: 8px; margin-bottom: 4px; }
.model-tag { font-size: 12px; font-weight: 700; color: var(--brand); }
.model-sub { font-size: 11px; color: var(--text-3); }
.metric-cards { display: grid; grid-template-columns: repeat(2, 1fr); gap: 8px; margin-bottom: 6px; }
.metric-cards.four { grid-template-columns: repeat(4, minmax(0, 1fr)); gap: 6px; }
.stat-card { background: var(--panel-2); border-radius: 10px; padding: 8px 10px; }
.stat-value { font-size: 16px; }
.note-line { font-size: 11px; color: var(--text-3); margin: 2px 0 4px; line-height: 1.45; }
.stat-label { color: var(--text-3); font-size: 11px; margin-bottom: 4px; }
.stat-value { font-size: 18px; font-weight: 750; color: var(--brand); font-family: var(--mono); }
.pname-line { margin-bottom: 8px; font-weight: 550; }
</style>
