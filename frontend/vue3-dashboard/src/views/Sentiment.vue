<template>
  <div>
    <h2>评论情感分类</h2>
    <div class="cards" v-if="summary.length">
      <div class="card">
        <div class="num">{{ summary[0].evaluated_rows }}</div>
        <div class="lbl">测试集评论</div>
      </div>
      <div class="card warn">
        <div class="num">{{ summary[0].mismatch_rows }}</div>
        <div class="lbl">情感与星级不一致</div>
      </div>
      <div class="card">
        <div class="num">{{ fmt(summary[0].average_confidence) }}</div>
        <div class="lbl">平均置信度</div>
      </div>
      <div class="card">
        <div class="num mono">{{ bestModel }}</div>
        <div class="lbl">验证集选定模型</div>
      </div>
    </div>

    <div class="panel">
      <h3>测试集模型对比</h3>
      <div ref="chartRef" class="chart"></div>
      <table>
        <thead>
          <tr>
            <th>模型</th><th>Accuracy</th><th>Macro-F1</th>
            <th>负面 Recall</th><th>负面 PR-AUC</th><th>ROC-AUC</th>
            <th>TN</th><th>FP</th><th>FN</th><th>TP</th>
          </tr>
        </thead>
        <tbody>
          <tr v-for="r in metrics" :key="r.model">
            <td><strong>{{ modelName(r.model) }}</strong></td>
            <td>{{ pct(r.accuracy) }}</td>
            <td>{{ pct(r.macro_f1) }}</td>
            <td>{{ pct(r.recall_negative) }}</td>
            <td>{{ pct(r.pr_auc) }}</td>
            <td>{{ pct(r.roc_auc) }}</td>
            <td>{{ r.tn }}</td><td>{{ r.fp }}</td><td>{{ r.fn }}</td><td>{{ r.tp }}</td>
          </tr>
        </tbody>
      </table>
    </div>

    <div class="panel">
      <h3>高置信度“文本—星级”不一致案例</h3>
      <table>
        <thead>
          <tr>
            <th>商品</th><th>星级</th><th>实际弱标签</th><th>文本预测</th>
            <th>正面概率</th><th>置信度</th><th>评论标题与正文</th>
          </tr>
        </thead>
        <tbody>
          <tr v-for="(r, i) in mismatches" :key="i">
            <td><span class="pname" :title="r.product_title">{{ r.product_title || r.parent_asin }}</span></td>
            <td>{{ r.rating }}</td>
            <td>{{ sentiment(r.actual_sentiment) }}</td>
            <td><span class="tag" :class="r.predicted_sentiment === 'positive' ? 'low' : 'high'">{{ sentiment(r.predicted_sentiment) }}</span></td>
            <td>{{ pct(r.positive_probability) }}</td>
            <td>{{ pct(r.confidence) }}</td>
            <td class="dim review-text">
              <strong>{{ r.review_title }}</strong><br>{{ r.text_preview }}
            </td>
          </tr>
        </tbody>
      </table>
    </div>
  </div>
</template>

<script setup>
import { ref, computed, onMounted, nextTick } from 'vue'
import * as echarts from 'echarts'
import api from '../api.js'

const metrics = ref([])
const summary = ref([])
const mismatches = ref([])
const chartRef = ref(null)

const fmt = (v) => { const n = Number(v); return Number.isFinite(n) ? n.toFixed(3) : v }
const pct = (v) => { const n = Number(v); return Number.isFinite(n) ? `${(n * 100).toFixed(2)}%` : v }
const arr = (d) => Array.isArray(d) ? d : []
const modelName = (v) => v === 'logistic_regression' ? '逻辑回归' : v === 'naive_bayes' ? '朴素贝叶斯' : v
const sentiment = (v) => v === 'positive' ? '正面' : v === 'negative' ? '负面' : v
const bestModel = computed(() => metrics.value.length ? modelName(metrics.value[0].model) : '-')

onMounted(async () => {
  try {
    const [m, s, cases] = await Promise.all([
      api.sentimentMetrics(), api.sentimentSummary(), api.sentimentMismatches()
    ])
    metrics.value = arr(m)
    summary.value = arr(s)
    mismatches.value = arr(cases)
    await nextTick()
    if (chartRef.value && metrics.value.length) {
      const rows = metrics.value
      echarts.init(chartRef.value).setOption({
        backgroundColor: 'transparent',
        legend: { textStyle: { color: '#5a6785' } },
        grid: { left: 50, right: 20, top: 36, bottom: 30 },
        xAxis: {
          type: 'category',
          data: rows.map(r => modelName(r.model)),
          axisLabel: { color: '#5a6785' }
        },
        yAxis: {
          type: 'value', min: 0, max: 1,
          axisLabel: { color: '#5a6785' },
          splitLine: { lineStyle: { color: '#e6eaf2' } }
        },
        series: [
          { name: 'Macro-F1', type: 'bar', data: rows.map(r => Number(r.macro_f1)), itemStyle: { color: '#4f5df0', borderRadius: [6, 6, 0, 0] } },
          { name: '负面 Recall', type: 'bar', data: rows.map(r => Number(r.recall_negative)), itemStyle: { color: '#f59e0b', borderRadius: [6, 6, 0, 0] } },
          { name: 'PR-AUC', type: 'bar', data: rows.map(r => Number(r.pr_auc)), itemStyle: { color: '#10b981', borderRadius: [6, 6, 0, 0] } }
        ]
      })
    }
  } catch (e) {
    console.error(e)
  }
})
</script>

<style scoped>
.cards { display: grid; grid-template-columns: repeat(4, 1fr); gap: 12px; margin: 14px 0; }
.card { background: var(--panel); border: 1px solid var(--border); border-radius: 12px; padding: 14px; text-align: center; }
.card.warn .num { color: #d97706; }
.num { font-size: 22px; font-weight: 800; color: var(--brand); }
.num.mono { font-size: 17px; }
.lbl { font-size: 11.5px; color: var(--text-3); margin-top: 4px; }
.chart { height: 260px; margin-bottom: 8px; }
.pname { display: inline-block; max-width: 240px; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; vertical-align: bottom; }
.review-text { max-width: 520px; white-space: normal; line-height: 1.5; }
</style>
