<template>
  <div class="alert-page">
    <div class="hero">
      <div class="hero-glow"></div>
      <div class="hero-main">
        <div class="hero-eyebrow">KAFKA + FLINK · EVENT-TIME WINDOW ALERTING</div>
        <h2>实时预警与数据接入</h2>
        <div class="hero-sub">外部实时流 → Kafka → Flink 5 秒事件时间窗口 → 三级四类规则 → 累计落盘 → 页面每 2 秒刷新</div>
      </div>
      <div class="hero-actions">
        <a class="export-btn" href="/api/report/alerts.csv">导出预警 CSV</a>
        <span class="hero-badge">● 实时轮询</span>
      </div>
    </div>

    <!-- 实时处理与累计指标 -->
    <div class="stat-strip">
      <div class="st"><span>累计保存告警</span><b>{{ n(stats.total) }}</b></div>
      <div class="st"><span>近 1 分钟新增</span><b class="c-blue">{{ n(stats.recent_60s) }}</b></div>
      <div class="st"><span>实时流速率（条/秒）</span><b class="c-cyan">{{ fmt(live.events_per_sec) }}</b></div>
      <div class="st"><span>Flink 吞吐（事件/秒）</span><b>{{ fmt(flinkStats.throughput_events_per_sec) }}</b></div>
      <div class="st"><span>平均窗口延迟(ms)</span><b class="c-green">{{ fmt(flinkStats.avg_window_lag_ms) }}</b></div>
      <div class="st"><span>页面最后刷新</span><b class="sm">{{ lastRefresh || '—' }}</b></div>
    </div>

    <!-- 真实外部实时流接入 -->
    <div class="section-title"><span class="st-bar"></span>真实外部实时流<span class="st-pill">Wikimedia EventStreams · SSE</span></div>
    <div class="panel live-panel">
      <div class="panel-head">
        <h3>真实外部实时流 · Wikimedia EventStreams</h3>
        <span class="live-badge" :class="{ on: live.running }">{{ live.running ? '运行中' : '已停止' }}</span>
      </div>
      <p class="panel-desc">直连 Wikimedia 官方 SSE 实时编辑流（约 20~30 条/秒，无需密钥），把真实新事件映射为同结构消息写入 Kafka topic <code>amazon-reviews-replay</code>，由 Flink 实时窗口分析并自动刷新预警；可用 <code>LIVE_SOURCE=hn</code> 切换为 Hacker News 低速备选源。</p>
      <div class="live-metrics">
        <div><span>已处理条目</span><b>{{ n(live.items_polled) }}</b></div>
        <div><span>已推送 Kafka</span><b>{{ n(live.events_sent) }}</b></div>
        <div><span>实时速率（条/秒）</span><b>{{ fmt(live.events_per_sec) }}</b></div>
        <div><span>最近事件时间</span><b>{{ lastEventTime }}</b></div>
      </div>
      <div class="btn-row">
        <button class="btn-primary" :disabled="live.running || liveStarting" @click="toggleLive(true)">启动实时流</button>
        <button :disabled="!live.running" @click="toggleLive(false)">停止实时流</button>
        <span class="demo-tip" v-if="live.last_error">最近异常：{{ live.last_error }}</span>
      </div>
      <div class="live-msg" v-if="msg || warmup">
        {{ warmup ? '实时流已启动，Flink 正在初始化（约 20～30 秒后开始产出告警），期间实时流速率与条目数会先增长……' : msg }}
      </div>
    </div>

    <div class="demo-bar">
      <button @click="runReplay">历史回放（5 万条）</button>
      <button @click="load">刷新预警</button>
      <span class="dim">累计统计读取全量 flink_alerts.jsonl；下方明细表仅展示最近 30 条</span>
    </div>

    <!-- 累计可视化 -->
    <div class="section-title"><span class="st-bar"></span>累计统计与趋势<span class="st-pill">全量落盘数据 · 非最近 30 条</span></div>
    <div class="chart-grid">
      <div class="panel chart-panel">
        <div class="panel-head"><h3>累计告警类型分布</h3><span class="mini-badge">共 {{ n(stats.total) }} 条</span></div>
        <div ref="typeRef" class="chart"></div>
      </div>
      <div class="panel chart-panel">
        <div class="panel-head"><h3>累计告警等级分布</h3><span class="mini-badge">低 / 中 / 高</span></div>
        <div ref="levelRef" class="chart"></div>
      </div>
      <div class="panel chart-panel">
        <div class="panel-head"><h3>近 20 分钟告警趋势</h3><span class="mini-badge">每分钟新增 + 累计</span></div>
        <div ref="trendRef" class="chart"></div>
      </div>
      <div class="panel chart-panel">
        <div class="panel-head"><h3>高频告警对象 Top 8</h3><span class="mini-badge">按累计次数</span></div>
        <div ref="topRef" class="chart"></div>
      </div>
    </div>

    <div class="panel">
      <div class="panel-head"><h3>实时处理吞吐趋势</h3><span class="mini-badge">每 2 秒采样 · 最近 {{ throughputHistory.length }} 个点</span></div>
      <div ref="throughputRef" class="chart-thin"></div>
    </div>

    <div class="panel">
      <h3>预警规则（三级四类）</h3>
      <table>
        <thead><tr><th>规则</th><th>低风险</th><th>中风险</th><th>高风险</th></tr></thead>
        <tbody>
          <tr><td>评论量突增（burst）</td><td>≥ 8 条</td><td>≥ 15 条</td><td>≥ 40 条</td></tr>
          <tr><td>低评分比例升高</td><td>≥ 25% 且 ≥5 条</td><td>≥ 40%</td><td>≥ 70%</td></tr>
          <tr><td>异常评论集中</td><td>≥ 1 条</td><td>≥ 3 条</td><td>≥ 8 条</td></tr>
          <tr><td>单用户刷屏</td><td>≥ 3 条</td><td>≥ 5 条</td><td>≥ 10 条</td></tr>
        </tbody>
      </table>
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
            <option value="high">高</option><option value="medium">中</option><option value="low">低</option>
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
            <td>
              <router-link v-if="!String(a.parent_asin || '').match(/^(WM_|HN_)/)" class="pname" style="color:inherit;text-decoration:none" :title="a.product_title" :to="{ path: '/product', query: { asin: a.parent_asin } }">{{ a.product_title || a.parent_asin }}</router-link>
              <span v-else class="pname" :title="a.product_title">{{ a.product_title || a.parent_asin }}</span>
            </td>
            <td><span class="type-tag">{{ alertTypeText(a.alert_type) }}</span></td>
            <td><span class="lv-tag" :class="'lv-' + a.alert_level">{{ alertLvText(a.alert_level) }}</span></td>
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
const stats = ref({ total: 0, recent_60s: 0, type_dist: [], level_dist: [], top_asins: [], timeline: [] })
const flinkStats = ref({})
const live = ref({ running: false, items_polled: 0, events_sent: 0, events_per_sec: 0, last_event_at: 0, last_error: '' })
const throughputHistory = ref([])
const filterType = ref('')
const filterLevel = ref('')
const msg = ref('')
const warmup = ref(false)
const liveStarting = ref(false)
const typeRef = ref(null)
const levelRef = ref(null)
const trendRef = ref(null)
const topRef = ref(null)
const throughputRef = ref(null)
const timer = ref(null)
const lastRefresh = ref('')
const loading = ref(false)

const filteredAlerts = computed(() => alerts.value.filter(a =>
  (!filterType.value || a.alert_type === filterType.value) &&
  (!filterLevel.value || a.alert_level === filterLevel.value)))
const lastEventTime = computed(() => live.value.last_event_at ? new Date(Number(live.value.last_event_at)).toLocaleTimeString() : '—')
const fmt = (v) => { const x = Number(v); return Number.isFinite(x) ? (Number.isInteger(x) ? x.toLocaleString() : x.toFixed(2)) : (v ?? '—') }
const n = (v) => Number(v || 0).toLocaleString('zh-CN')
const arr = (d) => Array.isArray(d) ? d : []

function setChart(el, option) {
  if (!el) return
  const inst = echarts.getInstanceByDom(el) || echarts.init(el)
  inst.setOption(option, true)
}

function renderCumulative() {
  const typeDist = arr(stats.value.type_dist)
  const levelDist = arr(stats.value.level_dist)
  const top = arr(stats.value.top_asins)
  const timeline = arr(stats.value.timeline)
  setChart(typeRef.value, {
    backgroundColor: 'transparent',
    tooltip: { trigger: 'item', formatter: p => `${p.name}<br/>${p.value} 条（${p.percent}%）` },
    legend: { bottom: 0, itemWidth: 10, itemHeight: 10, textStyle: { color: '#5a6785', fontSize: 10 } },
    graphic: [
      { type: 'text', left: 'center', top: '40%', style: { text: n(stats.value.total), fill: '#1a2236', font: '800 20px Inter, sans-serif', textAlign: 'center' } },
      { type: 'text', left: 'center', top: '56%', style: { text: '累计告警', fill: '#8b97ad', font: '10px Inter, sans-serif', textAlign: 'center' } }
    ],
    series: [{
      type: 'pie', radius: ['52%', '74%'], center: ['50%', '45%'], label: { show: false },
      itemStyle: { borderColor: '#fff', borderWidth: 2, borderRadius: 5 },
      data: typeDist.map((r, i) => ({ name: alertTypeText(r.type), value: Number(r.cnt),
        itemStyle: { color: ['#4f5df0', '#f59e0b', '#ef4444', '#10b981'][i % 4] } }))
    }]
  })
  const colors = { low: '#3b82f6', medium: '#f59e0b', high: '#ef4444' }
  const lvNames = { low: '低风险', medium: '中风险', high: '高风险' }
  setChart(levelRef.value, {
    backgroundColor: 'transparent',
    tooltip: { trigger: 'item', formatter: p => `${p.name}<br/>${p.value} 条（${p.percent}%）` },
    legend: { bottom: 0, itemWidth: 10, itemHeight: 10, textStyle: { color: '#5a6785', fontSize: 10 } },
    series: [{
      type: 'pie', radius: ['46%', '74%'], center: ['50%', '45%'], roseType: 'radius',
      label: { formatter: '{b}\n{c}', color: '#1a2236', fontSize: 10 },
      itemStyle: { borderColor: '#fff', borderWidth: 2, borderRadius: 5 },
      data: levelDist.map(r => ({ name: lvNames[r.level] || r.level, value: Number(r.cnt),
        itemStyle: { color: colors[r.level] || '#94a3b8' } }))
    }]
  })
  let cum = Number(stats.value.total) - timeline.reduce((s, r) => s + Number(r.cnt || 0), 0)
  const cumSeries = timeline.map(r => (cum += Number(r.cnt || 0)))
  setChart(trendRef.value, {
    backgroundColor: 'transparent',
    tooltip: { trigger: 'axis' },
    legend: { bottom: 0, itemWidth: 10, itemHeight: 10, textStyle: { color: '#5a6785', fontSize: 10 } },
    grid: { left: 38, right: 44, top: 14, bottom: 40 },
    xAxis: { type: 'category', data: timeline.map(r => r.minute), axisLabel: { color: '#8b97ad', fontSize: 9 }, axisLine: { lineStyle: { color: '#e6eaf2' } } },
    yAxis: [
      { type: 'value', name: '新增', nameTextStyle: { color: '#8b97ad', fontSize: 9 }, axisLabel: { color: '#8b97ad', fontSize: 9 }, splitLine: { lineStyle: { color: '#eef1f8' } } },
      { type: 'value', name: '累计', nameTextStyle: { color: '#8b97ad', fontSize: 9 }, axisLabel: { color: '#8b97ad', fontSize: 9 }, splitLine: { show: false } }
    ],
    series: [
      { name: '每分钟新增', type: 'bar', barWidth: '52%', data: timeline.map(r => Number(r.cnt)), itemStyle: { color: '#93a4f7', borderRadius: [4, 4, 0, 0] } },
      { name: '累计', type: 'line', yAxisIndex: 1, smooth: true, symbol: 'circle', symbolSize: 4, data: cumSeries, lineStyle: { color: '#06b6d4', width: 2 }, itemStyle: { color: '#06b6d4' } }
    ]
  })
  const topLabels = top.map(r => String(r.title || r.parent_asin))
  setChart(topRef.value, {
    backgroundColor: 'transparent',
    grid: { left: 205, right: 46, top: 8, bottom: 16 },
    tooltip: { trigger: 'axis', axisPointer: { type: 'shadow' }, formatter: ps => {
      const r = top[ps[0].dataIndex]
      return `${r.title || r.parent_asin}<br/><span style="color:#8b97ad">${r.parent_asin}</span><br/>累计告警：<b>${r.cnt}</b> 条`
    } },
    xAxis: { type: 'value', axisLabel: { color: '#8b97ad', fontSize: 9 }, splitLine: { lineStyle: { color: '#eef1f8' } } },
    yAxis: { type: 'category', inverse: true, data: topLabels, axisLine: { show: false }, axisTick: { show: false }, axisLabel: { color: '#5a6785', fontSize: 10, formatter: v => v.length > 18 ? v.slice(0, 17) + '…' : v } },
    series: [{
      type: 'bar', barWidth: 13,
      data: top.map((r, i) => ({ value: Number(r.cnt), itemStyle: { color: i < 3 ? '#4f5df0' : '#93a4f7', borderRadius: [0, 5, 5, 0] } })),
      label: { show: true, position: 'right', color: '#5a6785', fontSize: 10 }
    }]
  })
}

function renderThroughput() {
  const h = throughputHistory.value
  setChart(throughputRef.value, {
    backgroundColor: 'transparent',
    tooltip: { trigger: 'axis' },
    grid: { left: 44, right: 20, top: 14, bottom: 24 },
    xAxis: { type: 'category', data: h.map(x => x.time), axisLabel: { color: '#8b97ad', fontSize: 9 }, axisLine: { lineStyle: { color: '#e6eaf2' } } },
    yAxis: { type: 'value', name: '事件/秒', nameTextStyle: { color: '#8b97ad', fontSize: 9 }, axisLabel: { color: '#8b97ad', fontSize: 9 }, splitLine: { lineStyle: { color: '#eef1f8' } } },
    series: [{
      type: 'line', smooth: true, symbol: 'none', data: h.map(x => x.v),
      lineStyle: { color: '#4f5df0', width: 2 },
      areaStyle: { color: { type: 'linear', x: 0, y: 0, x2: 0, y2: 1, colorStops: [{ offset: 0, color: 'rgba(79,93,240,.28)' }, { offset: 1, color: 'rgba(79,93,240,.02)' }] } }
    }]
  })
}

async function load() {
  loading.value = true
  try {
    const [al, st, fs, ls] = await Promise.all([
      api.alerts(), api.alertsStats(), api.flinkStats().catch(() => ({})), api.liveStatus().catch(() => ({}))
    ])
    alerts.value = arr(al)
    stats.value = st || stats.value
    flinkStats.value = fs || {}
    if (ls && ls.live) live.value = ls.live
    if (warmup.value && (Number(stats.value.total || 0) > 0 || Number(flinkStats.value.events_processed || 0) > 0)) {
      warmup.value = false
    }
    lastRefresh.value = new Date().toLocaleTimeString()
    const v = Number(flinkStats.value.throughput_events_per_sec || 0)
    throughputHistory.value = [...throughputHistory.value, { time: lastRefresh.value, v }].slice(-40)
    await nextTick()
    renderCumulative()
    renderThroughput()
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
  msg.value = on ? '正在启动实时流并自动拉起 Kafka / Flink…' : '正在停止实时流…'
  if (on) liveStarting.value = true
  try {
    if (on) {
      // 启动前前端立即归零，后端同步确保 Kafka 就绪、清空 JSONL 并自动拉起 FlinkAlertJob
      stats.value = { total: 0, recent_60s: 0, type_dist: [], level_dist: [], top_asins: [], timeline: [] }
      alerts.value = []
      flinkStats.value = {}
      throughputHistory.value = []
      await nextTick()
      renderCumulative()
      renderThroughput()
    }
    const r = on ? await api.liveStart() : await api.liveStop()
    if (r && r.live) live.value = r.live
    if (on) {
      warmup.value = true
      msg.value = ''
      await load()
    } else {
      warmup.value = false
      msg.value = '已停止实时流'
      await load()
    }
  } catch (e) {
    warmup.value = false
    msg.value = e.message || String(e)
  } finally {
    liveStarting.value = false
  }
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
.stat-strip { display: grid; grid-template-columns: repeat(6, 1fr); gap: 10px; }
.st { background: var(--panel); border: 1px solid var(--border); border-radius: 11px; padding: 10px 14px; box-shadow: var(--shadow); display: flex; flex-direction: column; }
.st span { font-size: 11px; color: var(--text-3); }
.st b { font-size: 18px; font-weight: 800; color: var(--brand); font-variant-numeric: tabular-nums; margin-top: 3px; }
.st b.c-blue { color: #3b82f6; }
.st b.c-cyan { color: #06b6d4; }
.st b.c-green { color: #10b981; }
.st b.sm { font-size: 14px; color: var(--text-2); }
.section-title { font-size: 15px; font-weight: 750; display: flex; align-items: center; gap: 9px; }
.st-bar { width: 4px; height: 16px; border-radius: 3px; background: var(--grad); }
.st-pill { font-size: 10.5px; font-weight: 600; color: var(--brand); background: rgba(79,93,240,.09); border: 1px solid rgba(79,93,240,.18); padding: 2px 9px; border-radius: 999px; }
.live-panel { margin-bottom: 0; }
.panel-head { display: flex; justify-content: space-between; align-items: center; gap: 8px; margin-bottom: 8px; }
.panel h3 { margin: 0; font-size: 13.5px; }
.live-badge { font-size: 10.5px; font-weight: 700; padding: 3px 10px; border-radius: 999px; background: #f1f5f9; color: #64748b; }
.live-badge.on { background: #d1fae5; color: #047857; }
.live-msg { margin-top: 8px; padding: 7px 10px; border-radius: 8px; background: #eef4ff; color: #2b4bb5; font-size: 12px; border: 1px solid #dbe7ff; }
.mini-badge { font-size: 10.5px; color: var(--text-3); background: var(--bg-soft); padding: 3px 9px; border-radius: 999px; }
.panel-desc { font-size: 11.5px; color: var(--text-2); line-height: 1.65; margin: 0 0 10px; }
.panel-desc code { font-family: var(--mono); color: var(--brand); background: #eef0ff; padding: 1px 5px; border-radius: 4px; }
.live-metrics { display: grid; grid-template-columns: repeat(4, 1fr); gap: 8px; margin-bottom: 10px; }
.live-metrics div { background: var(--panel-2); border: 1px solid var(--border); border-radius: 8px; padding: 7px 10px; display: flex; flex-direction: column; }
.live-metrics span { font-size: 10.5px; color: var(--text-3); }
.live-metrics b { font-size: 16px; font-weight: 800; color: var(--text); font-variant-numeric: tabular-nums; }
.btn-row { display: flex; gap: 8px; align-items: center; flex-wrap: wrap; }
.btn-primary { background: var(--grad); border: none; color: #fff; font-weight: 650; }
.btn-primary:hover { filter: brightness(1.08); color: #fff; border: none; }
.demo-tip { color: var(--brand); font-size: 11.5px; }
.demo-bar { display: flex; gap: 10px; align-items: center; margin: 0; flex-wrap: wrap; }
.chart-grid { display: grid; grid-template-columns: repeat(2, 1fr); gap: 14px; }
.chart-panel { margin-bottom: 0; }
.chart { height: 225px; }
.chart-thin { height: 155px; }
.pname { max-width: 280px; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; display: inline-block; vertical-align: bottom; font-weight: 550; }
.alert-head { display: flex; align-items: center; justify-content: space-between; gap: 10px; flex-wrap: wrap; }
.alert-filters { display: flex; align-items: center; gap: 8px; font-weight: 400; }
.type-tag { display: inline-block; padding: 2px 9px; border-radius: 999px; font-size: 11px; font-weight: 650; background: #eef0ff; color: #4338ca; }
.lv-tag { display: inline-block; padding: 2px 9px; border-radius: 999px; font-size: 11px; font-weight: 650; }
.lv-low { background: #dbeafe; color: #1d4ed8; }
.lv-medium { background: #fef3c7; color: #b45309; }
.lv-high { background: #fee2e2; color: #b91c1c; }
@media (max-width: 1200px) { .chart-grid { grid-template-columns: 1fr; } .stat-strip { grid-template-columns: repeat(3, 1fr); } }
</style>
