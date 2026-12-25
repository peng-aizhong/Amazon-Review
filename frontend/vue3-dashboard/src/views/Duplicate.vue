<template>
  <div>
    <div style="display:flex;align-items:center;justify-content:space-between">
      <h2>近重复评论发现</h2>
      <a class="btn-primary" style="text-decoration:none;display:inline-block;padding:8px 14px;font-size:13px"
         href="/api/report/duplicates.csv">导出重复对 CSV</a>
    </div>
    <div class="row">
      <div class="panel"><h3>各算法发现数量</h3><div ref="methodRef" class="chart"></div></div>
      <div class="panel"><h3>相似度分布</h3><div ref="simRef" class="chart"></div></div>
    </div>

    <div class="panel">
      <h3>相似评论对比（含原文）
        <select v-model="method" @change="load">
          <option value="">全部算法</option>
          <option value="sha1">完全重复（SHA1）</option>
          <option value="simhash">近重复（SimHash）</option>
          <option value="minhash">近重复（MinHash）</option>
        </select>
      </h3>

      <div v-for="(p, i) in items" :key="i" class="pair-card">
        <div class="pair-head">
          <span class="tag" :class="p.similarity_method === 'sha1' ? 'high' : 'medium'">{{ simText(p.similarity_method) }}</span>
          <span class="sim">相似度 {{ fmt(p.similarity) }}</span>
          <span class="pname" :title="p.product_title_1">{{ p.product_title_1 }}</span>
        </div>
        <div class="compare">
          <div class="side">
            <div class="side-label">
              评论 A · 用户 <span class="mono">{{ p.user_id_1 }}</span><br>
              发表于 <span class="mono">{{ fmtTime(p.timestamp_1) }}</span>
            </div>
            <p class="text">{{ p.text_1 || '（无原文）' }}</p>
          </div>
          <div class="side">
            <div class="side-label">
              评论 B · 用户 <span class="mono">{{ p.user_id_2 }}</span><br>
              发表于 <span class="mono">{{ fmtTime(p.timestamp_2) }}</span>
            </div>
            <p class="text">{{ p.text_2 || '（无原文）' }}</p>
          </div>
        </div>
      </div>
      <div v-if="!items.length" class="dim">暂无数据，请先运行实验三</div>
    </div>
  </div>
</template>

<script setup>
import { ref, onMounted, nextTick } from 'vue'
import * as echarts from 'echarts'
import api from '../api.js'
import { simText } from '../labels.js'

const items = ref([])
const method = ref('')
const methodRef = ref(null); const simRef = ref(null)
const fmt = (v) => { const n = Number(v); return Number.isFinite(n) ? n.toFixed(2) : v }
const short = (u) => !u ? '' : (u.length > 12 ? u.slice(0, 10) + '…' : u)
function fmtTime(v) {
  if (!v) return '-'
  const n = Number(v)
  if (!Number.isFinite(n) || n <= 0) return String(v)
  return new Date(n).toLocaleString('zh-CN', { hour12: false })
}
const arr = (d) => Array.isArray(d) ? d : []

async function load() {
  items.value = arr(await api.dupList(method.value))
}

onMounted(async () => {
  load()
  const sum = await api.dupSummary()
  const byMethod = Array.isArray(sum.by_method) ? sum.by_method : []
  const simDist = Array.isArray(sum.sim_dist) ? sum.sim_dist : []
  await nextTick()
  if (methodRef.value) {
    echarts.init(methodRef.value).setOption({
      backgroundColor: 'transparent',
      xAxis: { type: 'category', data: byMethod.map(r => simText(r.similarity_method)), axisLabel: { color: '#5a6785' } },
      yAxis: { type: 'value', axisLabel: { color: '#5a6785' }, splitLine: { lineStyle: { color: '#e6eaf2' } } },
      series: [{ type: 'bar', data: byMethod.map(r => Number(r.cnt)), itemStyle: { color: '#06b6d4', borderRadius: [6, 6, 0, 0] }, barWidth: 40 }]
    })
  }
  if (simRef.value) {
    echarts.init(simRef.value).setOption({
      backgroundColor: 'transparent',
      xAxis: { type: 'category', data: simDist.map(r => r.bucket), axisLabel: { color: '#5a6785' } },
      yAxis: { type: 'value', axisLabel: { color: '#5a6785' }, splitLine: { lineStyle: { color: '#e6eaf2' } } },
      series: [{ type: 'bar', data: simDist.map(r => Number(r.cnt)), itemStyle: { color: '#4f5df0', borderRadius: [6, 6, 0, 0] }, barWidth: 36 }]
    })
  }
})
</script>

<style scoped>
.row { display: grid; grid-template-columns: 1fr 1fr; gap: 14px; }
.chart { height: 240px; }
.pair-card {
  border: 1px solid var(--border); border-radius: 12px;
  padding: 12px 14px; margin-bottom: 12px; background: var(--panel-2);
}
.pair-head {
  display: flex; gap: 12px; align-items: center; margin-bottom: 10px; flex-wrap: wrap;
}
.sim { font-family: var(--mono); color: var(--brand); font-weight: 650; font-size: 13px; }
.pname {
  color: var(--text-2); font-size: 12.5px;
  max-width: 360px; overflow: hidden; text-overflow: ellipsis; white-space: nowrap;
}
.compare { display: grid; grid-template-columns: 1fr 1fr; gap: 12px; }
.side {
  background: var(--panel); border: 1px solid var(--border); border-radius: 10px; padding: 10px 12px;
}
.side-label {
  font-size: 11px; color: var(--text-3); text-transform: uppercase;
  letter-spacing: .5px; margin-bottom: 6px;
}
.text {
  margin: 0; color: var(--text); line-height: 1.55; font-size: 13px;
  max-height: 88px; overflow: auto;
}
</style>
