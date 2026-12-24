<template>
  <div>
    <div style="display:flex;align-items:center;justify-content:space-between">
      <h2>评论异常检测</h2>
      <a class="btn-primary" style="text-decoration:none;display:inline-block;padding:8px 14px;font-size:13px"
         :href="'/api/report/anomaly.csv' + (level ? '?level=' + level : '')">导出异常 CSV</a>
    </div>
    <div class="row">
      <div class="panel"><h3>异常等级分布</h3><div ref="distRef" class="chart"></div></div>
      <div class="panel"><h3>异常原因 Top</h3><div ref="reasonRef" class="chart"></div></div>
    </div>
    <div class="panel">
      <h3>高异常评论（按分数排序）
        <select v-model="level" @change="load">
          <option value="">全部</option>
          <option value="high">高</option><option value="medium">中</option><option value="low">低</option><option value="normal">正常</option>
        </select>
      </h3>
      <table>
        <thead><tr>
          <th>商品名称</th><th>用户</th><th>评分</th><th>日期</th><th>异常分</th><th>等级</th><th>原因</th>
        </tr></thead>
        <tbody>
          <tr v-for="(r, i) in items" :key="i">
            <td><router-link class="pname" style="color:inherit;text-decoration:none" :title="r.product_title" :to="{ path: '/product', query: { asin: r.parent_asin } }">{{ r.product_title || r.parent_asin }}</router-link></td>
            <td class="mono">{{ r.user_label || r.user_id }}</td>
            <td>{{ r.rating }}</td>
            <td>{{ r.review_date }}</td>
            <td>{{ fmt(r.anomaly_score) }}</td>
            <td><span class="tag" :class="r.anomaly_level">{{ lvText(r.anomaly_level) }}</span></td>
            <td class="dim">{{ reasonText(r.anomaly_reason) }}</td>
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
import { lvText, reasonText } from '../labels.js'

const items = ref([]); const level = ref('')
const distRef = ref(null); const reasonRef = ref(null)
const fmt = (v) => { const n = Number(v); return Number.isFinite(n) ? n.toFixed(3) : v }

function parseArr(d, key) {
  if (Array.isArray(d)) return d
  if (d && typeof d[key] === 'string') { try { return JSON.parse(d[key]) } catch { return [] } }
  return Array.isArray(d) ? d : []
}

async function load() {
  items.value = await api.anomalyList(level.value)
}

onMounted(async () => {
  load()
  const dist = parseArr(await api.anomalyDist())
  const reasons = parseArr(await api.anomalyReasons())
  await nextTick()
  if (distRef.value) {
    echarts.init(distRef.value).setOption({
      backgroundColor: 'transparent',
      xAxis: { type: 'category', data: dist.map(r => lvText(r.anomaly_level)), axisLabel: { color: '#5a6785' } },
      yAxis: { type: 'value', axisLabel: { color: '#5a6785' }, splitLine: { lineStyle: { color: '#e6eaf2' } } },
      series: [{ type: 'bar', data: dist.map(r => Number(r.cnt)), itemStyle: { color: '#4f5df0', borderRadius: [6, 6, 0, 0] }, barWidth: 36 }]
    })
  }
  if (reasonRef.value) {
    echarts.init(reasonRef.value).setOption({
      backgroundColor: 'transparent',
      grid: { left: 10, right: 30, top: 10, bottom: 10, containLabel: true },
      xAxis: { type: 'value', axisLabel: { color: '#5a6785' }, splitLine: { lineStyle: { color: '#e6eaf2' } } },
      yAxis: { type: 'category', data: reasons.map(r => reasonText(r.reason)).reverse(), axisLabel: { color: '#5a6785' } },
      series: [{ type: 'bar', data: reasons.map(r => Number(r.cnt)).reverse(), itemStyle: { color: '#ef4444', borderRadius: [0, 6, 6, 0] }, barWidth: 16 }]
    })
  }
})
</script>

<style scoped>
.row { display: grid; grid-template-columns: 1fr 1fr; gap: 14px; }
.chart { height: 260px; }
.pname { max-width: 280px; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; display: inline-block; vertical-align: bottom; font-weight: 550; }
</style>
