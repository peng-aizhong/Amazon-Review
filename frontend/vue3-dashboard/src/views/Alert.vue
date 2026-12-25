<template>
  <div class="alert-page">
    <div class="hero">
      <div class="hero-glow"></div>
      <div class="hero-main">
        <div class="hero-eyebrow">KAFKA + FLINK · EVENT-TIME WINDOW ALERTING</div>
        <h2>实时预警与数据接入</h2>
        <div class="hero-sub">Kafka → Flink 10 秒事件时间窗口 → 四类规则 → 实时 JSONL → 页面每 2 秒刷新</div>
      </div>
      <div class="hero-actions">
        <a class="export-btn" href="/api/report/alerts.csv">导出预警 CSV</a>
        <span class="hero-badge">● 实时轮询</span>
      </div>
    </div>

    <!-- 实时处理指标 -->
    <div class="stat-strip">
      <div class="st"><span>已处理事件</span><b>{{ n(flinkStats.events_processed) }}</b></div>
      <div class="st"><span>已产出告警</span><b>{{ n(flinkStats.alerts_emitted) }}</b></div>
      <div class="st"><span>吞吐（事件/秒）</span><b>{{ fmt(flinkStats.throughput_events_per_sec) }}</b></div>
      <div class="st"><span>平均窗口延迟(ms)</span><b>{{ fmt(flinkStats.avg_window_lag_ms) }}</b></div>
      <div class="st"><span>页面最后刷新</span><b>{{ lastRefresh || '—' }}</b></div>
    </div>

    <!-- 方案 A + B：实时数据接入 -->
    <div class="section-title"><span class="st-bar"></span>实时数据接入<span class="st-pill">外部真实流 + 手动上报</span></div>
    <div class="ingest-row">
      <div class="panel live-panel">
        <div class="panel-head">
          <h3>方案 A · Hacker News 真实外部实时流</h3>
          <span class="live-badge" :class="{ on: live.running }">{{ live.running ? '运行中' : '已停止' }}</span>
        </div>
        <p class="panel-desc">增量轮询 Hacker News 官方 Firebase API（无需密钥），把持续产生的真实英文评论映射为事件写入 Kafka topic <code>amazon-reviews-replay</code>，由 Flink 实时窗口分析。</p>
        <div class="live-metrics">
          <div><span>已拉取条目</span><b>{{ n(live.items_polled) }}</b></div>
          <div><span>已推送 Kafka</span><b>{{ n(live.events_sent) }}</b></div>
          <div><span>最新 item_id</span><b>{{ n(live.last_item_id) }}</b></div>
        </div>
        <div class="btn-row">
          <button class="btn-primary" :disabled="live.running" @click="toggleLive(true)">启动实时流</button>
          <button :disabled="!live.running" @click="toggleLive(false)">停止实时流</button>
          <span class="demo-tip" v-if="live.last_error">最近异常：{{ live.last_error }}</span>
        </div>
      </div>
      <div class="panel manual-panel">
        <div class="panel-head">
          <h3>方案 B · 实时评论上报</h3>
          <span class="mini-badge">手动提交 / 突发压测</span>
        </div>
        <div class="form-grid">
          <label>用户 ID<input v-model="form.user_id" placeholder="如 live_user_01" /></label>
          <label>商品 / 主题 ID<input v-model="form.parent_asin" placeholder="如 LIVE_DEMO" /></label>
          <label>评分<select v-model.number="form.rating"><option :value="1">1 星</option><option :value="2">2 星</option><option :value="3">3 星</option><option :value="4">4 星</option><option :value="5">5 星</option></select></label>
          <label class="full">评论内容<input v-model="form.text" placeholder="输入一条新评论，提交后约 10 秒在下方预警列表可见" /></label>
        </div>
        <div class="btn-row">
          <button class="btn-primary" @click="submitOne">发送一条</button>
          <button @click="submitBurst(20)">突发压测 20 条（低分）</button>
          <button @click="submitBurst(20, 1)">单用户刷屏 20 条</button>
          <span class="demo-tip" v-if="msg">{{ msg }}</span>
        </div>
      </div>
    </div>

    <div class="demo-bar">
      <button @click="runReplay">历史回放（5 万条）</button>
      <button @click="load">刷新预警</button>
      <span class="dim">历史回放使用 Amazon 2023 快照；上方两个入口产生与旧数据集不同的新数据</span>
    </div>

    <!-- 实时分析可视化 -->
    <div class="row3">
      <div class="panel"><h3>预警类型分布</h3><div ref="pieRef" class="chart"></div></div>
      <div class="panel"><h3>预警等级分布</h3><div ref="levelRef" class="chart"></div></div>
      <div class="panel">
        <h3>预警规则</h3>
        <table>
          <thead><tr><th>规则</th><th>条件</th></tr></thead>
          <tbody>
            <tr><td>评论量突增</td><td>窗口评论 ≥15 条（≥40 为高）</td></tr>
            <tr><td>低评分比例升高</td><td>低评分占比 ≥40%（≥70% 为高）</td></tr>
            <tr><td>异常评论集中</td><td>异常评论 ≥3 条（≥8 为高）</td></tr>
            <tr><td>单用户刷屏</td><td>同一用户窗口 ≥5 条（≥10 为高）</td></tr>
          </tbody>
        </table>
      </div>
    </div>

    <div class="panel">
      <h3 class="alert-head">实时预警事件（最近 30 条）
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
          <th>商品 / 主题</th><th>类型</th><th>等级</th><th>窗口评论</th><th>均分</th><th>低评分比</th><th>说明</th>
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
const flinkStats = ref({})
const live = ref({ running: false, items_polled: 0, events_sent: 0, last_item_id: 0, last_error: '' })
const form = ref({ user_id: 'live_user_01', parent_asin: 'LIVE_BURST', rating: 1, text: '' })
const filterType = ref('')
const filterLevel = ref('')
const msg = ref('')
const pieRef = ref(null)
const levelRef = ref(null)
const timer = ref(null)
const lastRefresh = ref('')
const loading = ref(false)

const filteredAlerts = computed(() => alerts.value.filter(a =>
  (!filterType.value || a.alert_type === filterType.value) &&
  (!filterLevel.value || a.alert_level === filterLevel.value)))
const fmt = (v) => { const n = Number(v); return Number.isFinite(n) ? (Number.isInteger(n) ? n.toLocaleString() : n.toFixed(2)) : (v ?? '—') }
const n = (v) => Number(v || 0).toLocaleString('zh-CN')
const arr = (d) => Array.isArray(d) ? d : []

function setChart(el, option) {
  if (!el) return
  const inst = echarts.getInstanceByDom(el) || echarts.init(el)
  inst.setOption(option, true)
}

async function load() {
  loading.value = true
  try {
    alerts.value = arr(await api.alerts())
    lastRefresh.value = new Date().toLocaleTimeString()
    const dist = {}
    const lv = {}
    alerts.value.forEach(a => {
      dist[a.alert_type] = (dist[a.alert_type] || 0) + 1
      lv[a.alert_level] = (lv[a.alert_level] || 0) + 1
    })
    await nextTick()
    const colors = ['#4f5df0', '#f59e0b', '#ef4444', '#10b981']
    setChart(pieRef.value, {
      backgroundColor: 'transparent',
      tooltip: { trigger: 'item', formatter: p => `${p.name}：${p.value} 条（${p.percent}%）` },
      legend: { bottom: 0, itemWidth: 10, itemHeight: 10, textStyle: { color: '#5a6785', fontSize: 11 } },
      series: [{
        type: 'pie', radius: ['46%', '72%'], center: ['50%', '44%'],
        data: Object.entries(dist).map(([k, v], i) => ({ name: alertTypeText(k), value: v, itemStyle: { color: colors[i % colors.length] } })),
        label: { color: '#1a2236', fontSize: 11, formatter: '{b}\n{d}%' },
        itemStyle: { borderRadius: 6, borderColor: '#fff', borderWidth: 2 }
      }]
    })
    const lvData = [['high', '高', '#ef4444'], ['medium', '中', '#f59e0b']].map(([k, name, color]) =>
      ({ value: lv[k] || 0, name, itemStyle: { color } }))
    setChart(levelRef.value, {
      backgroundColor: 'transparent',
      grid: { left: 44, right: 46, top: 16, bottom: 24 },
      tooltip: { trigger: 'axis', axisPointer: { type: 'shadow' } },
      xAxis: { type: 'value', axisLabel: { color: '#8b97ad', fontSize: 10 }, splitLine: { lineStyle: { color: '#eef1f8' } } },
      yAxis: { type: 'category', data: ['中风险', '高风险'], axisLine: { show: false }, axisTick: { show: false }, axisLabel: { color: '#5a6785', fontSize: 11 } },
      series: [{
        type: 'bar', barWidth: 26, showBackground: true, backgroundStyle: { color: '#f1f4fb', borderRadius: 6 },
        data: [lvData[1], lvData[0]],
        label: { show: true, position: 'right', color: '#1a2236', formatter: p => `${p.value} 条` }
      }]
    })
    try { flinkStats.value = await api.flinkStats() || {} } catch (e) { /* 可选指标 */ }
    try {
      const s = await api.liveStatus()
      if (s && s.live) live.value = s.live
    } catch (e) { /* 可选指标 */ }
  } catch (e) { /* 失败保留上次数据 */ }
  loading.value = false
}

async function runReplay() {
  msg.value = '提交中…'
  try {
    await api.runJob('replay')
    msg.value = 'Kafka 回放已提交，Flink 需提前运行消费'
    load()
  } catch (e) { msg.value = e.message }
}

async function toggleLive(on) {
  msg.value = on ? '启动实时流中…' : '停止实时流…'
  try {
    const r = on ? await api.liveStart() : await api.liveStop()
    if (r && r.live) live.value = r.live
    msg.value = on ? '已启动 Hacker News 实时流' : '已停止'
  } catch (e) { msg.value = e.message }
}

async function submitOne() {
  msg.value = '发送中…'
  try {
    const r = await api.streamReview(form.value)
    msg.value = `已写入 Kafka（${r.parent_asin}），约 10 秒后触发窗口预警`
    form.value.text = ''
    load()
  } catch (e) { msg.value = '发送失败：' + (e.message || 'Kafka 不可用') }
}

async function submitBurst(count, fixedUser = null) {
  msg.value = '压测发送中…'
  try {
    const body = { parent_asin: form.value.parent_asin || 'LIVE_BURST', count, rating: form.value.rating }
    if (fixedUser) body.user_id = form.value.user_id || 'burst_user'
    const r = await api.streamBurst(body)
    msg.value = `已发送 ${r.sent} 条实时评论，等待 Flink 窗口触发`
    load()
  } catch (e) { msg.value = '发送失败：' + (e.message || 'Kafka 不可用') }
}

onMounted(() => {
  load()
  timer.value = setInterval(() => { if (!loading.value) load() }, 2000)
})
onBeforeUnmount(() => { if (timer.value) clearInterval(timer.value) })
</script>

<style scoped>
.alert-page { display: flex; flex-direction: column; gap: 14px; }
.hero {
  position: relative; overflow: hidden; border-radius: 16px; padding: 18px 24px;
  background: linear-gradient(120deg, #3546d8 0%, #4f5df0 48%, #06b6d4 100%);
  color: #fff; display: flex; justify-content: space-between; align-items: center; gap: 16px;
  box-shadow: 0 10px 28px rgba(79, 93, 240, .24);
}
.hero-glow { position: absolute; right: -60px; top: -120px; width: 360px; height: 360px; border-radius: 50%; background: radial-gradient(circle, rgba(255,255,255,.24), transparent 65%); pointer-events: none; }
.hero-main, .hero-actions { position: relative; z-index: 1; }
.hero-eyebrow { font-size: 10.5px; letter-spacing: 1.4px; opacity: .82; font-weight: 650; }
.hero h2 { color: #fff; margin: 4px 0; font-size: 21px; }
.hero-sub { font-size: 12px; opacity: .88; }
.hero-actions { display: flex; align-items: center; gap: 10px; flex-shrink: 0; }
.export-btn { text-decoration: none; background: rgba(255,255,255,.96); color: #3b48d6; padding: 8px 14px; border-radius: 9px; font-size: 12px; font-weight: 700; }
.hero-badge { font-size: 11px; font-weight: 650; padding: 6px 12px; border-radius: 999px; background: rgba(255,255,255,.16); border: 1px solid rgba(255,255,255,.32); }
.stat-strip { display: grid; grid-template-columns: repeat(5, 1fr); gap: 10px; }
.st { background: var(--panel); border: 1px solid var(--border); border-radius: 11px; padding: 10px 14px; box-shadow: var(--shadow); display: flex; flex-direction: column; }
.st span { font-size: 11px; color: var(--text-3); }
.st b { font-size: 18px; font-weight: 800; color: var(--brand); font-variant-numeric: tabular-nums; margin-top: 3px; }
.section-title { font-size: 15px; font-weight: 750; display: flex; align-items: center; gap: 9px; }
.st-bar { width: 4px; height: 16px; border-radius: 3px; background: var(--grad); }
.st-pill { font-size: 10.5px; font-weight: 600; color: var(--brand); background: rgba(79,93,240,.09); border: 1px solid rgba(79,93,240,.18); padding: 2px 9px; border-radius: 999px; }
.ingest-row { display: grid; grid-template-columns: 1fr 1fr; gap: 14px; }
.live-panel, .manual-panel { margin-bottom: 0; }
.panel-head { display: flex; justify-content: space-between; align-items: center; gap: 8px; margin-bottom: 8px; }
.panel h3 { margin: 0; font-size: 13.5px; }
.live-badge { font-size: 10.5px; font-weight: 700; padding: 3px 10px; border-radius: 999px; background: #f1f5f9; color: #64748b; }
.live-badge.on { background: #d1fae5; color: #047857; }
.mini-badge { font-size: 10.5px; color: var(--text-3); background: var(--bg-soft); padding: 3px 9px; border-radius: 999px; }
.panel-desc { font-size: 11.5px; color: var(--text-2); line-height: 1.65; margin: 0 0 10px; }
.panel-desc code { font-family: var(--mono); color: var(--brand); background: #eef0ff; padding: 1px 5px; border-radius: 4px; }
.live-metrics { display: grid; grid-template-columns: repeat(3, 1fr); gap: 8px; margin-bottom: 10px; }
.live-metrics div { background: var(--panel-2); border: 1px solid var(--border); border-radius: 8px; padding: 7px 10px; display: flex; flex-direction: column; }
.live-metrics span { font-size: 10.5px; color: var(--text-3); }
.live-metrics b { font-size: 16px; font-weight: 800; color: var(--text); font-variant-numeric: tabular-nums; }
.btn-row { display: flex; gap: 8px; align-items: center; flex-wrap: wrap; }
.btn-primary { background: var(--grad); border: none; color: #fff; font-weight: 650; }
.btn-primary:hover { filter: brightness(1.08); color: #fff; border: none; }
.demo-tip { color: var(--brand); font-size: 11.5px; }
.form-grid { display: grid; grid-template-columns: 1fr 1fr 90px; gap: 8px; margin-bottom: 10px; }
.form-grid label { font-size: 11px; color: var(--text-2); display: flex; flex-direction: column; gap: 3px; }
.form-grid label.full { grid-column: 1 / -1; }
.form-grid input, .form-grid select { width: 100%; padding: 5px 8px; font-size: 12px; }
.demo-bar { display: flex; gap: 10px; align-items: center; margin: 0; flex-wrap: wrap; }
.row3 { display: grid; grid-template-columns: repeat(3, 1fr); gap: 14px; }
.row3 .panel { margin-bottom: 0; }
.chart { height: 240px; }
.pname { max-width: 280px; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; display: inline-block; vertical-align: bottom; font-weight: 550; }
.alert-head { display: flex; align-items: center; justify-content: space-between; gap: 10px; flex-wrap: wrap; }
.alert-filters { display: flex; align-items: center; gap: 8px; font-weight: 400; }
@media (max-width: 1200px) { .ingest-row, .row3 { grid-template-columns: 1fr; } .stat-strip { grid-template-columns: repeat(3, 1fr); } }
</style>
