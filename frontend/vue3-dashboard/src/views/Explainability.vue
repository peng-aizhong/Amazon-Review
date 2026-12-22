<template>
  <div>
    <h2>模型可解释性</h2>
    <div class="panel">
      <h3>趋势预测：线性回归系数与随机森林特征重要性</h3>
      <div class="row">
        <div>
          <h4>线性回归系数（Top 10）</h4>
          <div ref="lrRef" class="chart"></div>
        </div>
        <div>
          <h4>随机森林特征重要性（Top 10）</h4>
          <div ref="rfRef" class="chart"></div>
        </div>
      </div>
    </div>

    <div class="panel">
      <h3>情感分类：逻辑回归关键词权重</h3>
      <div class="row">
        <div>
          <h4>推向正面情感的关键词</h4>
          <div ref="positiveRef" class="chart"></div>
        </div>
        <div>
          <h4>推向负面情感的关键词</h4>
          <div ref="negativeRef" class="chart"></div>
        </div>
      </div>
    </div>

    <div class="panel">
      <h3>商品 KMeans：标准化簇中心热力图</h3>
      <div ref="heatRef" class="heatmap"></div>
    </div>

    <div class="panel formula">
      <h3>解释口径</h3>
      <ul>
        <li><strong>趋势预测：</strong>线性回归使用系数方向与大小；随机森林使用特征重要性。</li>
        <li><strong>情感分类：</strong>使用 CountVectorizer 的可还原词表和带类别权重逻辑回归系数。</li>
        <li><strong>商品分群：</strong>KMeans 中心位于标准化特征空间，中心绝对值越大，该群在该特征上越偏离总体。</li>
        <li><strong>边界：</strong>模型解释用于辅助分析，不能单独证明虚假评论、商品故障或因果效果。</li>
      </ul>
    </div>
  </div>
</template>

<script setup>
import { ref, onMounted, nextTick } from 'vue'
import * as echarts from 'echarts'
import api from '../api.js'

const lrRef = ref(null)
const rfRef = ref(null)
const positiveRef = ref(null)
const negativeRef = ref(null)
const heatRef = ref(null)

const featureLabels = {
  log_review_count: '评论数(log)',
  avg_rating: '平均评分',
  rating_variance: '评分方差',
  low_rating_ratio: '差评率',
  high_rating_ratio: '好评率',
  verified_purchase_ratio: '验证购买率',
  helpful_positive_rate: 'helpful比例',
  log_avg_text_length: '文本长度(log)',
  daily_concentration: '单日集中度',
  lag_1: '上月值',
  lag_2: '前2月',
  lag_3: '前3月',
  lag_6: '前6月',
  lag_12: '前12月',
  rolling_mean_3: '近3月均值',
  rolling_mean_6: '近6月均值',
  rolling_mean_12: '近12月均值',
  lag_growth_3: '滞后增长(3月)',
  lag_growth_6: '滞后增长(6月)'
}
const label = (v) => featureLabels[v] || v
const arr = (d) => Array.isArray(d) ? d : []

function horizontalChart(el, rows, valueKey, color) {
  if (!el) return
  const sorted = [...rows].reverse()
  const data = sorted.map(r => {
    const value = Number(r[valueKey])
    return typeof color === 'function'
      ? { value, itemStyle: { color: color(value) } }
      : value
  })
  echarts.init(el).setOption({
    backgroundColor: 'transparent',
    grid: { left: 115, right: 25, top: 15, bottom: 30 },
    tooltip: { trigger: 'axis' },
    xAxis: { type: 'value', axisLabel: { color: '#5a6785' }, splitLine: { lineStyle: { color: '#e6eaf2' } } },
    yAxis: {
      type: 'category',
      data: sorted.map(r => label(r.feature || r.term)),
      axisLabel: { color: '#5a6785' }
    },
    series: [{
      type: 'bar',
      data,
      itemStyle: {
        color: typeof color === 'function' ? '#4f5df0' : color,
        borderRadius: [0, 6, 6, 0]
      },
      barWidth: 18
    }]
  })
}

onMounted(async () => {
  try {
    const [trend, sentiment, kmeans] = await Promise.all([
      api.explainTrend(), api.explainSentiment(), api.explainKMeans()
    ])
    await nextTick()

    const trendRows = arr(trend)
    const lr = trendRows.filter(r => r.model === 'linear_regression').slice(0, 10)
    const rf = trendRows.filter(r => r.model === 'random_forest').slice(0, 10)
    horizontalChart(
      lrRef.value,
      lr,
      'weight',
      value => value >= 0 ? '#4f5df0' : '#ef4444'
    )
    horizontalChart(rfRef.value, rf, 'weight', '#10b981')

    const sentRows = arr(sentiment)
    const cleanTerm = (term) => /^[a-z][a-z'-]{2,}$/i.test(String(term))
    const pos = sentRows
      .filter(r => r.direction === 'positive' && cleanTerm(r.term))
      .slice(0, 12)
    const neg = sentRows
      .filter(r => r.direction === 'negative' && cleanTerm(r.term))
      .slice(0, 12)
    horizontalChart(positiveRef.value, pos, 'coefficient', '#10b981')
    horizontalChart(negativeRef.value, neg, 'abs_coefficient', '#ef4444')

    if (heatRef.value) {
      const rows = arr(kmeans)
      const features = [...new Set(rows.map(r => r.feature))]
      const clusters = [...new Set(rows.map(r => `#${r.cluster_id} ${r.cluster_label}`))]
      const data = rows.map(r => [
        features.indexOf(r.feature),
        clusters.indexOf(`#${r.cluster_id} ${r.cluster_label}`),
        Number(r.standardized_center)
      ])
      echarts.init(heatRef.value).setOption({
        backgroundColor: 'transparent',
        tooltip: {
          formatter: p => `${clusters[p.value[1]]}<br/>${label(features[p.value[0]])}: ${Number(p.value[2]).toFixed(3)}`
        },
        grid: { left: 130, right: 30, top: 25, bottom: 95 },
        xAxis: {
          type: 'category',
          data: features.map(label),
          splitArea: { show: true },
          axisLabel: { color: '#5a6785', rotate: 35 }
        },
        yAxis: {
          type: 'category',
          data: clusters,
          splitArea: { show: true },
          axisLabel: { color: '#5a6785' }
        },
        visualMap: {
          min: -2, max: 2, calculable: true,
          orient: 'horizontal', left: 'center', bottom: 5,
          inRange: { color: ['#2563eb', '#f8fafc', '#dc2626'] },
          textStyle: { color: '#5a6785' }
        },
        series: [{
          type: 'heatmap',
          data,
          label: { show: true, formatter: p => Number(p.value[2]).toFixed(2) },
          emphasis: { itemStyle: { shadowBlur: 8, shadowColor: 'rgba(0,0,0,.25)' } }
        }]
      })
    }
  } catch (e) {
    console.error(e)
  }
})
</script>

<style scoped>
.row { display: grid; grid-template-columns: 1fr 1fr; gap: 16px; }
.chart { height: 330px; }
.heatmap { height: 300px; }
h4 { margin: 5px 0 10px; color: var(--text-2); }
.formula ul { margin: 8px 0 4px 20px; line-height: 1.8; }
@media (max-width: 1100px) { .row { grid-template-columns: 1fr; } }
</style>
