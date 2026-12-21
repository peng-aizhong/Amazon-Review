<template>
  <div>
    <h2>用户异常行为</h2>
    <p class="hint">
      从 4 个角度给每个用户打风险分：<strong>评论频率</strong>、<strong>短时爆发</strong>（1小时内连发）、
      <strong>极端评分</strong>（全1星或全5星）、<strong>覆盖面</strong>（评论商品过多）。
      4 项加权平均 → 0~1 分；≥0.7 判为高风险。用户是 Amazon 匿名 ID，无显示名
    </p>
    <div class="row">
      <div class="panel"><h3>用户异常等级分布</h3><div ref="distRef" class="chart"></div></div>
      <div class="panel"><h3>UserRisk 公式</h3>
        <div class="formula">UserRisk = 0.25×Frequency + 0.25×Burst + 0.25×RatingPattern + 0.25×Activity</div>
      </div>
    </div>
    <div class="panel">
      <h3>高风险用户 Top20 <span class="dim">风险≥0.7：短时爆发 + 极端评分 + 高频 + 广覆盖的组合</span></h3>
      <table>
        <thead><tr>
          <th>用户</th><th>评论数</th><th>均分</th><th>商品数</th><th>短间隔</th><th>风险分</th><th>等级</th><th>原因</th>
        </tr></thead>
        <tbody>
          <tr v-for="(r, i) in items" :key="i">
            <td class="mono">{{ r.user_label || r.user_id }}</td>
            <td>{{ r.review_count }}</td>
            <td>{{ fmt(r.avg_rating) }}</td>
            <td>{{ r.product_count }}</td>
            <td>{{ r.short_interval_count }}</td>
            <td>{{ fmt(r.user_risk_score) }}</td>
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

const items = ref([]); const distRef = ref(null)
const fmt = (v) => { const n = Number(v); return Number.isFinite(n) ? n.toFixed(3) : v }
const arr = (d) => Array.isArray(d) ? d : []

onMounted(async () => {
  items.value = arr(await api.usersAnomaly())
  const dist = arr(await api.usersLevel())
  await nextTick()
  if (distRef.value) {
    echarts.init(distRef.value).setOption({
      backgroundColor: 'transparent',
      xAxis: { type: 'category', data: dist.map(r => lvText(r.anomaly_level)), axisLabel: { color: '#5a6785' } },
      yAxis: { type: 'value', axisLabel: { color: '#5a6785' }, splitLine: { lineStyle: { color: '#e6eaf2' } } },
      series: [{ type: 'bar', data: dist.map(r => Number(r.cnt)), itemStyle: { color: '#f59e0b', borderRadius: [6, 6, 0, 0] }, barWidth: 40 }]
    })
  }
})
</script>

<style scoped>
.row { display: grid; grid-template-columns: 1fr 1fr; gap: 14px; }
.chart { height: 260px; }
.formula { background: var(--panel-2); border-radius: 10px; padding: 16px; font-family: var(--mono); font-size: 13px; margin-top: 12px; }
</style>
