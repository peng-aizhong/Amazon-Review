<template>
  <div>
    <h2>商品风险评估</h2>
    <p class="hint">六维加权风险代理评分 · 名称来自商品库 · 不代表真实故障概率</p>
    <div class="row">
      <div class="panel"><h3>风险等级分布</h3><div ref="pieRef" class="chart"></div></div>
      <div class="panel"><h3>风险 Top10 商品</h3><div ref="barRef" class="chart2"></div></div>
    </div>
    <div class="panel">
      <h3>高/中风险商品列表
        <select v-model="level" @change="load">
          <option value="">全部</option>
          <option value="high">高风险</option><option value="medium">中风险</option><option value="low">低风险</option>
        </select>
      </h3>
      <table>
        <thead><tr>
          <th>商品名称</th><th>风险分</th><th>等级</th><th>评论数</th><th>均分</th><th>异常比例</th><th>重复比例</th><th>原因</th>
        </tr></thead>
        <tbody>
          <tr v-for="(r, i) in items" :key="i">
            <td><span class="pname" :title="r.product_title">{{ r.product_title || r.parent_asin }}</span></td>
            <td>{{ fmt(r.product_risk_score) }}</td>
            <td><span class="tag" :class="r.risk_level">{{ riskText(r.risk_level) }}</span></td>
            <td>{{ r.review_count }}</td>
            <td>{{ fmt(r.avg_rating) }}</td>
            <td>{{ fmt(r.anomaly_ratio) }}</td>
            <td>{{ fmt(r.duplicate_ratio) }}</td>
            <td class="dim">{{ reasonText(r.risk_reason) }}</td>
          </tr>
        </tbody>
      </table>
    </div>
  </div>
</template>

<script setup>
import { ref, onMounted, nextTick } from 'vue'
import * as echarts from 'echarts'
import api from '../api.js'
import { riskText, reasonText } from '../labels.js'

const items = ref([]); const level = ref('')
const pieRef = ref(null); const barRef = ref(null)
const fmt = (v) => { const n = Number(v); return Number.isFinite(n) ? n.toFixed(3) : v }
const arr = (d) => Array.isArray(d) ? d : []

async function load() { items.value = arr(await api.riskList(level.value)) }

function short(t) { return t && t.length > 22 ? t.slice(0, 22) + '…' : (t || '') }

onMounted(async () => {
  load()
  const [dist, top] = await Promise.all([api.riskDist(), api.riskTop()])
  await nextTick()
  const distArr = arr(dist); const topArr = arr(top)
  if (pieRef.value) {
    echarts.init(pieRef.value).setOption({
      backgroundColor: 'transparent',
      legend: { bottom: 0, textStyle: { color: '#5a6785' } },
      series: [{
        type: 'pie', radius: ['45%', '70%'],
        data: distArr.map(r => ({ name: riskText(r.risk_level), value: Number(r.cnt) })),
        label: { color: '#5a6785' },
        itemStyle: { borderRadius: 6, borderColor: '#fff', borderWidth: 2 }
      }]
    })
  }
  if (barRef.value) {
    echarts.init(barRef.value).setOption({
      backgroundColor: 'transparent',
      grid: { left: 10, right: 30, top: 10, bottom: 10, containLabel: true },
      xAxis: { type: 'value', axisLabel: { color: '#5a6785' }, splitLine: { lineStyle: { color: '#e6eaf2' } } },
      yAxis: {
        type: 'category',
        data: topArr.map(r => short(r.product_title || r.parent_asin)).reverse(),
        axisLabel: { color: '#5a6785', width: 150, overflow: 'truncate' }
      },
      series: [{
        type: 'bar',
        data: topArr.map(r => Number(r.product_risk_score)).reverse(),
        itemStyle: { color: '#ef4444', borderRadius: [0, 6, 6, 0] }, barWidth: 14
      }],
      tooltip: {
        trigger: 'axis',
        formatter: (ps) => {
          const i = topArr.length - 1 - ps[0].dataIndex
          const r = topArr[i]
          return `${r.product_title || r.parent_asin}<br/>风险分：${r.product_risk_score}`
        }
      }
    })
  }
})
</script>

<style scoped>
.row { display: grid; grid-template-columns: 1fr 1.2fr; gap: 14px; }
.chart { height: 280px; }
.chart2 { height: 300px; }
.pname { max-width: 280px; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; display: inline-block; vertical-align: bottom; font-weight: 550; }
</style>
