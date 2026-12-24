<template>
  <div>
    <div style="display:flex;align-items:center;justify-content:space-between">
      <h2>商品 KMeans 分群</h2>
      <a class="btn-primary" style="text-decoration:none;display:inline-block;padding:8px 14px;font-size:13px"
         :href="'/api/report/clusters.csv' + (selectedCluster !== '' ? '?cluster=' + selectedCluster : '')">导出聚类 CSV</a>
    </div>
    <div class="cards">
      <div class="card"><div class="num">{{ metrics.selected_k || '-' }}</div><div class="lbl">选定簇数 K</div></div>
      <div class="card"><div class="num">{{ fmt(metrics.silhouette) }}</div><div class="lbl">轮廓系数</div></div>
      <div class="card"><div class="num">{{ metrics.product_count || '-' }}</div><div class="lbl">参与聚类商品</div></div>
      <div class="card"><div class="num">{{ metrics.feature_count || '-' }}</div><div class="lbl">输入特征数</div></div>
    </div>

    <div class="row">
      <div class="panel">
        <h3>K 值选择：轮廓系数</h3>
        <div ref="kRef" class="chart"></div>
      </div>
      <div class="panel">
        <h3>各商品群规模与平均差评率</h3>
        <div ref="clusterRef" class="chart"></div>
      </div>
    </div>

    <div class="panel">
      <h3>商品群画像</h3>
      <table>
        <thead><tr>
          <th>群</th><th>解释名称</th><th>商品数</th><th>平均评论量</th>
          <th>平均评分</th><th>评分方差</th><th>差评率</th><th>验证购买率</th>
          <th>helpful 比例</th><th>平均文本长度</th><th>单日集中度</th>
        </tr></thead>
        <tbody>
          <tr v-for="r in profile" :key="r.cluster_id">
            <td>#{{ r.cluster_id }}</td>
            <td><span class="tag low">{{ r.cluster_label }}</span></td>
            <td>{{ r.product_count }}</td>
            <td>{{ fmt(r.avg_review_count) }}</td>
            <td>{{ fmt(r.avg_rating) }}</td>
            <td>{{ fmt(r.avg_rating_variance) }}</td>
            <td>{{ pct(r.avg_low_rating_ratio) }}</td>
            <td>{{ pct(r.avg_verified_purchase_ratio) }}</td>
            <td>{{ pct(r.avg_helpful_positive_rate) }}</td>
            <td>{{ fmt(r.avg_text_length) }}</td>
            <td>{{ pct(r.avg_daily_concentration) }}</td>
          </tr>
        </tbody>
      </table>
    </div>

    <div class="panel">
      <h3>
        商品列表
        <select v-model="selectedCluster" @change="loadProducts">
          <option value="">全部群</option>
          <option v-for="r in profile" :key="r.cluster_id" :value="r.cluster_id">
            #{{ r.cluster_id }} {{ r.cluster_label }}
          </option>
        </select>
      </h3>
      <table>
        <thead><tr>
          <th>群</th><th>商品</th><th>类别</th><th>评论数</th><th>均分</th>
          <th>差评率</th><th>验证率</th><th>helpful</th>
        </tr></thead>
        <tbody>
          <tr v-for="r in products" :key="r.parent_asin">
            <td><span class="tag low">#{{ r.cluster_id }} {{ r.cluster_label }}</span></td>
            <td><router-link class="pname" style="color:inherit;text-decoration:none" :title="r.product_title" :to="{ path: '/product', query: { asin: r.parent_asin } }">{{ r.product_title || r.parent_asin }}</router-link></td>
            <td class="dim">{{ r.main_category || '-' }}</td>
            <td>{{ r.review_count }}</td>
            <td>{{ fmt(r.avg_rating) }}</td>
            <td>{{ pct(r.low_rating_ratio) }}</td>
            <td>{{ pct(r.verified_purchase_ratio) }}</td>
            <td>{{ pct(r.helpful_positive_rate) }}</td>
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

const metrics = ref({})
const kEvaluation = ref([])
const profile = ref([])
const products = ref([])
const selectedCluster = ref('')
const kRef = ref(null)
const clusterRef = ref(null)

const fmt = (v) => { const n = Number(v); return Number.isFinite(n) ? n.toFixed(4) : v }
const pct = (v) => { const n = Number(v); return Number.isFinite(n) ? `${(n * 100).toFixed(2)}%` : v }
const arr = (d) => Array.isArray(d) ? d : []

async function loadProducts() {
  products.value = arr(await api.clusterProducts(selectedCluster.value))
}

onMounted(async () => {
  try {
    const [m, ev, p] = await Promise.all([
      api.clusterMetrics(), api.clusterKEvaluation(), api.clusterProfile()
    ])
    metrics.value = m || {}
    kEvaluation.value = arr(ev)
    profile.value = arr(p)
    await loadProducts()
    await nextTick()

    if (kRef.value) {
      echarts.init(kRef.value).setOption({
        backgroundColor: 'transparent',
        tooltip: { trigger: 'axis' },
        grid: { left: 55, right: 20, top: 30, bottom: 35 },
        xAxis: { type: 'category', data: kEvaluation.value.map(r => `K=${r.k}`), axisLabel: { color: '#5a6785' } },
        yAxis: { type: 'value', axisLabel: { color: '#5a6785' }, splitLine: { lineStyle: { color: '#e6eaf2' } } },
        series: [{
          type: 'line', smooth: true, symbolSize: 8,
          data: kEvaluation.value.map(r => Number(r.silhouette)),
          itemStyle: { color: '#4f5df0' }, areaStyle: { color: 'rgba(79,93,240,.10)' }
        }]
      })
    }

    if (clusterRef.value) {
      const rows = profile.value
      echarts.init(clusterRef.value).setOption({
        backgroundColor: 'transparent',
        tooltip: { trigger: 'axis' },
        legend: { textStyle: { color: '#5a6785' } },
        grid: { left: 50, right: 55, top: 36, bottom: 55 },
        xAxis: {
          type: 'category',
          data: rows.map(r => `#${r.cluster_id} ${r.cluster_label}`),
          axisLabel: { color: '#5a6785', rotate: 25 }
        },
        yAxis: [
          { type: 'value', name: '商品数', axisLabel: { color: '#5a6785' }, splitLine: { lineStyle: { color: '#e6eaf2' } } },
          { type: 'value', name: '差评率', axisLabel: { color: '#5a6785', formatter: v => `${(v * 100).toFixed(0)}%` }, splitLine: { show: false } }
        ],
        series: [
          { name: '商品数', type: 'bar', data: rows.map(r => Number(r.product_count)), itemStyle: { color: '#4f5df0', borderRadius: [6, 6, 0, 0] } },
          { name: '平均差评率', type: 'line', yAxisIndex: 1, data: rows.map(r => Number(r.avg_low_rating_ratio)), itemStyle: { color: '#ef4444' } }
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
.num { font-size: 23px; font-weight: 800; color: var(--brand); }
.lbl { font-size: 11.5px; color: var(--text-3); margin-top: 4px; }
.row { display: grid; grid-template-columns: 1fr 1fr; gap: 14px; }
.chart { height: 280px; }
h3 select { margin-left: 10px; }
.pname { display: inline-block; max-width: 360px; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; vertical-align: bottom; }
@media (max-width: 1100px) { .row { grid-template-columns: 1fr; } .cards { grid-template-columns: repeat(2, 1fr); } }
</style>
