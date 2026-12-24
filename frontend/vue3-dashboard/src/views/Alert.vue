<template>
  <div>
    <div style="display:flex;align-items:center;justify-content:space-between">
      <h2>实时预警</h2>
      <a class="btn-primary" style="text-decoration:none;display:inline-block;padding:8px 14px;font-size:13px"
         href="/api/report/alerts.csv">导出预警 CSV</a>
    </div>
    <div class="demo-bar">
      <button class="btn-primary" @click="runReplay">重放 Kafka</button>
      <button @click="load">刷新预警</button>
      <span class="demo-tip" v-if="msg">{{ msg }}</span>
    </div>

    <div class="row">
      <div class="panel"><h3>预警类型分布</h3><div ref="pieRef" class="chart"></div></div>
      <div class="panel">
        <h3>预警规则</h3>
        <table>
          <thead><tr><th>规则</th><th>条件</th></tr></thead>
          <tbody>
            <tr><td>评论量突增</td><td>窗口评论 ≥15 条（≥40 为高）</td></tr>
            <tr><td>低评分比例升高</td><td>低评分占比 ≥40%</td></tr>
            <tr><td>异常评论集中</td><td>异常评论 ≥3 条</td></tr>
            <tr><td>单用户刷屏</td><td>同一用户窗口 ≥5 条</td></tr>
          </tbody>
        </table>
      </div>
    </div>

    <div class="panel">
      <h3 class="alert-head">预警事件（商品名称）
        <span class="alert-filters">
          <select v-model="filterType">
            <option value="">全部类型</option>
            <option value="burst">评论量突增</option>
            <option value="low_rating_ratio">低评分比例升高</option>
            <option value="anomaly_cluster">异常评论集中</option>
            <option value="user_burst">单用户刷屏</option>
          </select>
          <select v-model="filterLevel">
            <option value="">全部等级</option>
            <option value="high">高</option>
            <option value="medium">中</option>
          </select>
          <span class="dim">共 {{ filteredAlerts.length }} 条</span>
        </span>
      </h3>
      <table>
        <thead><tr>
          <th>商品名称</th><th>类型</th><th>等级</th><th>窗口评论</th><th>均分</th><th>低评分比</th><th>说明</th>
        </tr></thead>
        <tbody>
          <tr v-for="(a, i) in filteredAlerts" :key="i">
            <td><router-link class="pname" style="color:inherit;text-decoration:none" :title="a.product_title" :to="{ path: '/product', query: { asin: a.parent_asin } }">{{ a.product_title || a.parent_asin }}</router-link></td>
            <td><span class="tag" :class="a.alert_level">{{ alertTypeText(a.alert_type) }}</span></td>
            <td>{{ alertLvText(a.alert_level) }}</td>
            <td>{{ a.review_count }}</td>
            <td>{{ fmt(a.avg_rating) }}</td>
            <td>{{ fmt(a.low_rating_ratio) }}</td>
            <td class="dim">{{ alertDesc(a.alert_description) }}</td>
          </tr>
        </tbody>
      </table>
    </div>
  </div>
</template>

<script setup>
import { ref, computed, onMounted, onBeforeUnmount, nextTick } from 'vue'
import * as echarts from 'echarts'
import api from '../api.js'
import { alertTypeText, alertLvText, alertDesc } from '../labels.js'

const alerts = ref([])
const filterType = ref('')
const filterLevel = ref('')
const filteredAlerts = computed(() => alerts.value.filter(a => (!filterType.value || a.alert_type === filterType.value) && (!filterLevel.value || a.alert_level === filterLevel.value)))
const pieRef = ref(null)
const msg = ref('')
const fmt = (v) => { const n = Number(v); return Number.isFinite(n) ? n.toFixed(3) : v }
const arr = (d) => Array.isArray(d) ? d : []

async function load() {
  loading.value = true
  try {
  alerts.value = arr(await api.alerts())
  lastRefresh.value = new Date().toLocaleTimeString()
  const dist = {}
  alerts.value.forEach(a => { dist[a.alert_type] = (dist[a.alert_type] || 0) + 1 })
  await nextTick()
  if (pieRef.value) {
    echarts.init(pieRef.value).setOption({
      backgroundColor: 'transparent',
      legend: { bottom: 0, textStyle: { color: '#5a6785' } },
      series: [{
        type: 'pie', radius: ['45%', '70%'],
        data: Object.entries(dist).map(([k, v]) => ({ name: alertTypeText(k), value: v })),
        label: { color: '#5a6785' },
        itemStyle: { borderRadius: 6, borderColor: '#fff', borderWidth: 2 }
      }]
    })
  }
  } catch (e) { /* 失败保留上次数据 */ }
  loading.value = false
}

async function runReplay() {
  msg.value = '提交中…'
  try {
    await api.runJob('replay')
    msg.value = 'Kafka 回放已提交，Flink 需单独启动消费'
    load()
  } catch (e) { msg.value = e.message }
}

const timer = ref(null)
const lastRefresh = ref('')
const loading = ref(false)

onMounted(() => {
  load()
  timer.value = setInterval(() => { if (!loading.value) load() }, 2000)
})
onBeforeUnmount(() => { if (timer.value) clearInterval(timer.value) })
</script>

<style scoped>
.row { display: grid; grid-template-columns: 1fr 1fr; gap: 14px; }
.chart { height: 260px; }
.demo-bar { display: flex; gap: 10px; align-items: center; margin-bottom: 12px; }
.btn-primary { background: var(--grad); border: none; color: #fff; font-weight: 650; }
.btn-primary:hover { filter: brightness(1.08); color: #fff; border: none; }
.demo-tip { color: var(--brand); font-size: 13px; }
.pname { max-width: 280px; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; display: inline-block; vertical-align: bottom; font-weight: 550; }
.alert-head { display: flex; align-items: center; justify-content: space-between; gap: 10px; flex-wrap: wrap; }
.alert-filters { display: flex; align-items: center; gap: 8px; font-weight: 400; }
</style>
