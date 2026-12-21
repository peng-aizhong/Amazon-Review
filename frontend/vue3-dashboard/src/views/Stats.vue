<template>
  <div>
    <h2>评论统计分析</h2>
    <p class="hint">评分 / 文本 / 用户 / 商品 / 时间 · 全部来自 50 万条评论真实统计</p>
    <div class="row">
      <div class="panel"><h3>评分分布 <span class="dim">五档评论数（高分占比高是本数据真实特征）</span></h3><div ref="ratingRef" class="chart"></div></div>
      <div class="panel"><h3>月度评论量</h3><div ref="timeRef" class="chart"></div></div>
    </div>
    <div class="row">
      <div class="panel"><h3>文本长度 vs 评分 <span class="dim">2-4 星长度接近（~340字）；1星263字、5星198字</span></h3><div ref="boxRef" class="chart"></div></div>
      <div class="panel"><h3>用户评论数分布 <span class="dim">多数用户只评论过 1-2 次</span></h3><div ref="tailRef" class="chart"></div></div>
    </div>
    <div class="panel">
      <h3>商品评论量 Top10</h3>
      <table>
        <thead><tr><th>商品名称</th><th>评论数</th><th>均分</th><th>低评分比例</th></tr></thead>
        <tbody>
          <tr v-for="(r, i) in topProducts" :key="i">
            <td><span class="pname" :title="r.product_title">{{ r.product_title || r.parent_asin }}</span></td>
            <td>{{ r.review_count }}</td>
            <td>{{ fmt(r.avg_rating) }}</td>
            <td>{{ fmt(r.low_rating_ratio) }}</td>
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
import { bucketText } from '../labels.js'

const topProducts = ref([])
const ratingRef = ref(null); const timeRef = ref(null); const boxRef = ref(null); const tailRef = ref(null)
const fmt = (v) => { const n = Number(v); return Number.isFinite(n) ? n.toFixed(3) : v }

const arr = (d) => Array.isArray(d) ? d : []

onMounted(async () => {
  const [rating, time, top, textBy, tail] = await Promise.all([
    api.statsRating(), api.statsTime(), api.statsTopProducts(),
    api.statsTextByRating(), api.statsUserTail()
  ])
  topProducts.value = arr(top)
  await nextTick()
  const mk = (el, opt) => { if (el) echarts.init(el).setOption({ backgroundColor: 'transparent', ...opt }) }

  const ratingArr = arr(rating)
  const rOrder = ['low','mid','high']
  const rMap = Object.fromEntries(ratingArr.map(r => [r.rating_bucket, r]))
  const rData = rOrder.map(k => rMap[k]).filter(Boolean)
  mk(ratingRef.value, {
    xAxis: { type: 'category', data: rData.map(r => bucketText(r.rating_bucket)), axisLabel: { color: '#5a6785' } },
    yAxis: { type: 'value', axisLabel: { color: '#5a6785' }, splitLine: { lineStyle: { color: '#e6eaf2' } } },
    series: [{ type: 'bar', data: rData.map(r => Number(r.review_count)), itemStyle: { color: '#4f5df0', borderRadius: [6, 6, 0, 0] }, barWidth: 60 }]
  })
  const timeArr = arr(time)
  mk(timeRef.value, {
    xAxis: { type: 'category', data: timeArr.map(r => r.period), axisLabel: { color: '#5a6785', rotate: 45 } },
    yAxis: { type: 'value', axisLabel: { color: '#5a6785' }, splitLine: { lineStyle: { color: '#e6eaf2' } } },
    series: [{ type: 'line', smooth: true, data: timeArr.map(r => Number(r.review_count)), itemStyle: { color: '#10b981' } }]
  })
  const box = arr(textBy)
  mk(boxRef.value, {
    xAxis: { type: 'category', data: box.map(r => r.rating + '星'), axisLabel: { color: '#5a6785' } },
    yAxis: { type: 'value', axisLabel: { color: '#5a6785' }, splitLine: { lineStyle: { color: '#e6eaf2' } } },
    series: [
      { name: 'P25-P75', type: 'custom', renderItem: (params, api) => {
        const x = api.coord([api.value(0), 0])[0]
        const y1 = api.coord([0, api.value(1)])[1]
        const y2 = api.coord([0, api.value(2)])[1]
        return { type: 'rect', shape: { x: x-12, y: Math.min(y1,y2), width: 24, height: Math.abs(y2-y1) }, style: { fill: 'rgba(6,182,212,0.18)' } }
      }, data: box.map((r,i) => [i, Number(r.text_length_p25), Number(r.text_length_p75)]) },
      { name: '平均长度', type: 'line', data: box.map(r => Number(r.text_length_mean)), itemStyle: { color: '#06b6d4' }, lineStyle: { width: 2.5 } }
    ],
    legend: { textStyle: { color: '#5a6785' }, top: 0 },
  })
  const tailArr = arr(tail)
  mk(tailRef.value, {
    xAxis: { type: 'category', data: tailArr.map(r => r.bucket), axisLabel: { color: '#5a6785' } },
    yAxis: { type: 'value', axisLabel: { color: '#5a6785' }, splitLine: { lineStyle: { color: '#e6eaf2' } } },
    series: [{ type: 'bar', data: tailArr.map(r => Number(r.cnt)), itemStyle: { color: '#4f5df0', borderRadius: [6, 6, 0, 0] }, barWidth: 36 }]
  })
})
</script>

<style scoped>
.row { display: grid; grid-template-columns: 1fr 1fr; gap: 14px; }
.chart { height: 260px; }
.pname { max-width: 320px; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; display: inline-block; vertical-align: bottom; font-weight: 550; }
</style>
