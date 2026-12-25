<template>
  <div class="user-page">
    <div class="page-head">
      <div>
        <h2>用户异常行为分析</h2>
        <div class="sub">基于行为特征的用户异常风险识别 · 历史数据回放 · 无真实标签口径</div>
      </div>
      <div style="display:flex;align-items:center;gap:10px">
        <a class="btn-primary" style="text-decoration:none;display:inline-block;padding:6px 12px;font-size:12px"
           href="/api/report/users.csv">导出用户 CSV</a>
        <span class="scope-badge">历史数据回放 · 无真实标签</span>
      </div>
    </div>

    <div class="notice">
      <strong>口径说明：</strong>本模块识别的是<strong>行为异常候选线索</strong>，不是“刷评用户认定”。
      数据集中没有真实刷评标签，因此不能计算真实识别准确率；五星评价集中或短时间评论增多只是行为线索，
      需结合评论内容、商品与人工抽样复核。评论数仅 1～2 条的用户标记为<strong>证据不足</strong>，不参与可靠风险判定。
    </div>

    <div class="kpis">
      <div class="kpi"><div class="kpi-label">分析用户数</div><div class="kpi-val">{{ n(ov.total_users) }}</div><div class="kpi-sub">全量用户行为画像</div></div>
      <div class="kpi"><div class="kpi-label">异常候选用户</div><div class="kpi-val accent">{{ n(ov.anomaly_candidates) }}</div><div class="kpi-sub">低 / 中 / 高风险合计（可评估）</div></div>
      <div class="kpi"><div class="kpi-label">高风险用户</div><div class="kpi-val red">{{ n(ov.high_risk_users) }}</div><div class="kpi-sub">风险分 ≥ 0.70 且样本充分</div></div>
      <div class="kpi"><div class="kpi-label">证据不足用户</div><div class="kpi-val dim">{{ n(ov.insufficient_users) }}</div><div class="kpi-sub">仅 1～2 条评论，不判定风险</div></div>
    </div>

    <div class="section-title">风险等级与分数分布</div>
    <div class="row3">
      <div class="panel">
        <h3>风险等级占比</h3>
        <div ref="donutRef" class="chart"></div>
      </div>
      <div class="panel">
        <h3>异常候选用户分布（放大低 / 中 / 高）</h3>
        <div ref="candRef" class="chart"></div>
      </div>
      <div class="panel">
        <h3>风险分数分布（不含证据不足）</h3>
        <div ref="histRef" class="chart"></div>
      </div>
    </div>

    <div class="panel">
      <h3>样本充分性分层</h3>
      <div class="evidence-grid">
        <div v-for="t in evidenceTiers" :key="t.key" class="ev-card" :class="t.key">
          <div class="ev-name">{{ t.label }}</div>
          <div class="ev-cnt">{{ n(evMap[t.key] ? evMap[t.key].cnt : 0) }} <small>人</small></div>
          <div class="ev-meta">{{ t.rule }} · 置信权重 {{ t.w }}</div>
          <div class="ev-pct">{{ evMap[t.key] ? evMap[t.key].pct : '0' }}% 的用户</div>
        </div>
      </div>
    </div>

    <div class="section-title">异常行为特征分析</div>
    <div class="feat-grid">
      <div v-for="f in featureCards" :key="f.key" class="feat-card">
        <div class="feat-top"><span class="feat-icon">{{ f.icon }}</span><span class="feat-name">{{ f.title }}</span></div>
        <div class="feat-desc">{{ f.desc }}</div>
        <div class="feat-bar"><div class="feat-fill" :style="{ width: Math.round((f.avg || 0) * 100) + '%' }"></div></div>
        <div class="feat-foot"><span>用户平均得分 <b>{{ fmt(f.avg) }}</b></span><span>触发规则 <b>{{ n(ruleMap[f.rule] || 0) }}</b> 人</span></div>
      </div>
    </div>

    <div class="section-title">风险评估模型说明与因素贡献</div>
    <div class="row">
      <div class="panel">
        <h3>UserRisk 计算模型</h3>
        <div class="formula">UserRisk = confidence × (0.25×Frequency + 0.35×Burst + 0.30×RatingPattern + 0.10×Activity)</div>
        <table class="mini">
          <thead><tr><th>维度</th><th>权重</th><th>含义与计算依据</th></tr></thead>
          <tbody>
            <tr><td>Frequency</td><td>0.25</td><td>评论频率 = 评论数 / max(活跃跨度, 7天)，在可评估用户上按 P5–P95 归一化</td></tr>
            <tr><td>Burst</td><td>0.35</td><td>评论突发性 = max(短间隔占比 P5–P95, 24h 评论集中度 P5–P95)，取较大值避免重复计分</td></tr>
            <tr><td>RatingPattern</td><td>0.30</td><td>极端评分模式 = |均分−3|/2 × (1−min(方差,1)) × min(评论数/10,1)，含样本阻尼</td></tr>
            <tr><td>Activity</td><td>0.10</td><td>跨商品覆盖数 product_count 在可评估用户上的 P5–P95 归一化（辅助指标）</td></tr>
          </tbody>
        </table>
        <div class="model-note">
          等级阈值：低风险 ≥ 0.40、中风险 ≥ 0.55、高风险 ≥ 0.70；证据不足（1～2 条）单独成级，置信权重 0。
          分位数归一化仅在评论数 ≥ 3 的用户上估计，避免被单评论用户压成退化阈值。
        </div>
      </div>
      <div class="panel">
        <h3>风险因素贡献（当前候选用户）</h3>
        <div v-if="focus" class="focus-box">
          <div class="focus-id">
            <span class="mono">{{ shortId(focus.user_id) }}</span>
            <button class="link-btn" @click="copyId(focus.user_id)">复制完整 ID</button>
            <span class="tag" :class="focus.anomaly_level">{{ userLvText(focus.anomaly_level) }}</span>
          </div>
          <div class="focus-meta">
            评论 {{ focus.review_count }} 条 · 跨商品 {{ focus.product_count }} 个 · 原始分 {{ fmt(focus.raw_risk_score) }}
            × 置信权重 {{ focus.confidence_weight }} = <b>{{ fmt(focus.user_risk_score) }}</b>
          </div>
          <div ref="contribRef" class="chart-sm"></div>
          <div class="focus-rule">{{ ruleText(focus.rule_detail) }}</div>
        </div>
        <div v-else class="empty">暂无可展示的候选用户</div>
      </div>
    </div>

    <div class="panel">
      <h3>异常候选用户明细
        <span class="hint-inline">按风险分排序，默认排除证据不足用户；点击“行为证据”查看评论时间线与四维贡献</span>
      </h3>
      <div class="filters">
        <label>风险等级
          <select v-model="level" @change="loadList">
            <option value="all">全部候选</option>
            <option value="high">高风险</option><option value="medium">中风险</option>
            <option value="low">低风险</option><option value="normal">正常（可评估）</option>
            <option value="insufficient">证据不足（示例）</option>
          </select>
        </label>
        <label>评论数
          <select v-model="minReviews" @change="loadList">
            <option value="">不限</option>
            <option value="3">≥ 3 条</option><option value="6">≥ 6 条</option><option value="11">≥ 11 条</option>
          </select>
        </label>
        <label>排序
          <select v-model="sortBy">
            <option value="risk">风险分降序</option>
            <option value="reviews">评论数降序</option>
          </select>
        </label>
        <button class="btn" @click="loadList">刷新</button>
        <span class="result-cnt">显示 {{ sortedItems.length }} 条</span>
      </div>
      <div class="table-wrap">
        <table>
          <thead><tr>
            <th>用户 ID</th><th>评论数</th><th>均分</th><th>商品数</th><th>24h 集中</th>
            <th>短间隔比</th><th>样本充分性</th><th>原始分</th><th>风险分</th><th>等级</th><th>触发规则</th><th>操作</th>
          </tr></thead>
          <tbody>
            <tr v-for="(r, i) in sortedItems" :key="i" :class="{ active: focus && focus.user_id === r.user_id }">
              <td class="mono uid" :title="r.user_id">
                <router-link style="color:inherit" :to="{ path: '/user', query: { user_id: r.user_id } }">{{ shortId(r.user_id) }}</router-link>
                <span class="copy" @click.stop="copyId(r.user_id)" title="复制完整 ID">⧉</span>
              </td>
              <td>{{ r.review_count }}</td>
              <td>{{ fmt(r.avg_rating) }}</td>
              <td>{{ r.product_count }}</td>
              <td>{{ r.max_reviews_in_24h }}/{{ r.review_count }}</td>
              <td>{{ fmt(r.short_interval_ratio) }}</td>
              <td><span class="ev-tag" :class="r.evidence_level">{{ evText(r.evidence_level) }}</span></td>
              <td class="dim">{{ fmt(r.raw_risk_score) }}</td>
              <td><b>{{ fmt(r.user_risk_score) }}</b></td>
              <td><span class="tag" :class="r.anomaly_level">{{ userLvText(r.anomaly_level) }}</span></td>
              <td class="dim rules">{{ reasonText(r.anomaly_reason) || '未触发明确规则' }}</td>
              <td><button class="link-btn" @click="openDetail(r)">行为证据</button></td>
            </tr>
          </tbody>
        </table>
      </div>
      <div class="foot-note">提示：点击用户 ID 可复制完整标识；“证据不足”用户不参与可靠风险排序，仅在选择该筛选时展示示例。</div>
    </div>

    <!-- 用户详情抽屉 -->
    <div v-if="drawer" class="drawer-mask" @click.self="drawer = false">
      <div class="drawer">
        <div class="drawer-head">
          <div>
            <h3>用户行为证据</h3>
            <div class="mono drawer-id">{{ detailProfile.user_id || focus.user_id }}</div>
          </div>
          <button class="close" @click="drawer = false">✕</button>
        </div>
        <div v-if="detailProfile.user_id" class="drawer-body">
          <div class="drawer-tags">
            <span class="tag" :class="detailProfile.anomaly_level">{{ userLvText(detailProfile.anomaly_level) }}</span>
            <span class="ev-tag" :class="detailProfile.evidence_level">{{ evText(detailProfile.evidence_level) }}</span>
            <span class="dim">置信权重 {{ detailProfile.confidence_weight }}</span>
          </div>
          <div class="calc-box">
            <div class="calc-title">风险分计算过程</div>
            <div>原始分 <b>{{ fmt(detailProfile.raw_risk_score) }}</b> × 置信权重 <b>{{ detailProfile.confidence_weight }}</b> = 最终风险分 <b>{{ fmt(detailProfile.user_risk_score) }}</b></div>
            <div class="calc-parts">
              <span>Frequency {{ fmt(detailProfile.frequency_score) }}×0.25 = {{ fmt(detailProfile.contrib_frequency) }}</span>
              <span>Burst {{ fmt(detailProfile.burst_score) }}×0.35 = {{ fmt(detailProfile.contrib_burst) }}</span>
              <span>RatingPattern {{ fmt(detailProfile.rating_pattern_score) }}×0.30 = {{ fmt(detailProfile.contrib_rating_pattern) }}</span>
              <span>Activity {{ fmt(detailProfile.activity_score) }}×0.10 = {{ fmt(detailProfile.contrib_activity) }}</span>
            </div>
          </div>
          <div class="rule-box"><b>触发规则：</b>{{ reasonText(detailProfile.anomaly_reason) || '未触发明确规则' }}<br><b>规则明细：</b>{{ ruleText(detailProfile.rule_detail) }}</div>
          <div class="calc-title" style="margin-top:14px">评论时间线（{{ timeline.length }} 条）</div>
          <div class="timeline">
            <div v-for="(t, i) in timeline" :key="i" class="tl-item">
              <div class="tl-head">
                <span class="mono">{{ t.review_date }}</span>
                <span class="stars">★ {{ t.rating }}</span>
                <span v-if="t.gap_hours !== null && t.gap_hours !== undefined" class="gap">距上一条 {{ t.gap_hours }} 小时</span>
                <span v-else class="gap">首条评论</span>
              </div>
              <div class="tl-prod">{{ t.product_title || t.parent_asin }}</div>
              <div class="tl-text">{{ t.text_preview }}</div>
            </div>
          </div>
        </div>
        <div v-else class="drawer-body empty">正在加载用户证据…</div>
      </div>
    </div>
  </div>
</template>

<script setup>
import { ref, computed, onMounted, nextTick } from 'vue'
import * as echarts from 'echarts'
import api from '../api.js'
import { reasonText, evText, userLvText } from '../labels.js'

const ov = ref({})
const items = ref([])
const level = ref('all')
const minReviews = ref('')
const sortBy = ref('risk')
const focus = ref(null)
const drawer = ref(false)
const detailProfile = ref({})
const timeline = ref([])
const donutRef = ref(null)
const candRef = ref(null)
const histRef = ref(null)
const contribRef = ref(null)

const fmt = (v) => { const n = Number(v); return Number.isFinite(n) ? n.toFixed(3) : (v ?? '—') }
const n = (v) => Number(v || 0).toLocaleString('zh-CN')
const arr = (d) => Array.isArray(d) ? d : []
const shortId = (v) => v ? (v.length > 14 ? v.slice(0, 12) + '…' : v) : ''
const ruleText = (v) => v ? String(v).replaceAll('；', '；') : ''

const evMap = computed(() => {
  const m = {}
  arr(ov.value.evidence_dist).forEach(r => { m[r.evidence_level] = r })
  return m
})
const ruleMap = computed(() => {
  const m = {}
  arr(ov.value.rule_hits).forEach(r => { m[r.rule] = Number(r.cnt || 0) })
  return m
})
const evidenceTiers = [
  { key: 'insufficient', label: '证据不足', rule: '1～2 条评论', w: '0.0' },
  { key: 'low_confidence', label: '低置信度观察', rule: '3～5 条', w: '0.5' },
  { key: 'preliminary', label: '初步风险评估', rule: '6～10 条', w: '0.8' },
  { key: 'reliable', label: '综合判断', rule: '≥ 11 条', w: '1.0' }
]
const featureCards = computed(() => {
  const f = arr(ov.value.feature_stats)[0] || {}
  return [
    { key: 'burst', icon: '⚡', title: '短时间集中评论', desc: '分析相邻评论间隔与 24h 集中程度', avg: Number(f.avg_burst || 0), rule: 'burst_reviews' },
    { key: 'rating', icon: '★', title: '极端评分模式', desc: '分析评分偏离与评分离散程度', avg: Number(f.avg_rating_pattern || 0), rule: 'extreme_rating_pattern' },
    { key: 'freq', icon: '◷', title: '用户活跃特征', desc: '单位时间评论频率与活跃跨度', avg: Number(f.avg_frequency || 0), rule: 'high_frequency' },
    { key: 'act', icon: '◫', title: '跨商品评论行为', desc: '涉及商品数量与覆盖广度', avg: Number(f.avg_activity || 0), rule: 'wide_coverage' }
  ]
})
const sortedItems = computed(() => {
  const list = [...items.value]
  if (sortBy.value === 'reviews') list.sort((a, b) => Number(b.review_count) - Number(a.review_count) || Number(b.user_risk_score) - Number(a.user_risk_score))
  else list.sort((a, b) => Number(b.user_risk_score) - Number(a.user_risk_score) || Number(b.review_count) - Number(a.review_count))
  return list
})

function setChart(el, option) {
  if (!el) return
  const inst = echarts.getInstanceByDom(el) || echarts.init(el)
  inst.setOption(option, true)
}

function renderCharts() {
  const dist = arr(ov.value.level_dist)
  const labelMap = { normal: '正常', low: '低风险', medium: '中风险', high: '高风险', insufficient: '证据不足' }
  const colorMap = { normal: '#10b981', low: '#3b82f6', medium: '#f59e0b', high: '#ef4444', insufficient: '#cbd5e1' }
  setChart(donutRef.value, {
    backgroundColor: 'transparent',
    tooltip: { trigger: 'item', formatter: p => `${p.name}<br/>${Number(p.value).toLocaleString()} 人（${p.percent}%）` },
    legend: { bottom: 0, itemWidth: 10, itemHeight: 10, textStyle: { color: '#5a6785', fontSize: 11 } },
    series: [{
      type: 'pie', radius: ['42%', '68%'], center: ['50%', '44%'], avoidLabelOverlap: true,
      label: { formatter: '{b}\n{d}%', color: '#1a2236', fontSize: 11 },
      data: dist.map(r => ({ name: labelMap[r.anomaly_level] || r.anomaly_level, value: Number(r.cnt), itemStyle: { color: colorMap[r.anomaly_level] || '#888' } }))
    }]
  })
  const cand = dist.filter(r => ['low', 'medium', 'high'].includes(r.anomaly_level))
  setChart(candRef.value, {
    backgroundColor: 'transparent',
    grid: { left: 66, right: 56, top: 16, bottom: 24 },
    tooltip: { trigger: 'axis', axisPointer: { type: 'shadow' } },
    xAxis: { type: 'value', axisLabel: { color: '#5a6785' }, splitLine: { lineStyle: { color: '#e6eaf2' } } },
    yAxis: { type: 'category', data: cand.map(r => labelMap[r.anomaly_level]), axisLabel: { color: '#5a6785' } },
    series: [{
      type: 'bar', barWidth: 22,
      data: cand.map(r => ({ value: Number(r.cnt), itemStyle: { color: colorMap[r.anomaly_level], borderRadius: [0, 6, 6, 0] } })),
      label: { show: true, position: 'right', color: '#1a2236', formatter: p => `${p.value} 人` }
    }]
  })
  const hist = arr(ov.value.score_hist)
  setChart(histRef.value, {
    backgroundColor: 'transparent',
    grid: { left: 40, right: 14, top: 16, bottom: 46 },
    tooltip: { trigger: 'axis' },
    xAxis: { type: 'category', data: hist.map(r => r.bucket), axisLabel: { color: '#5a6785', rotate: 35, fontSize: 10 } },
    yAxis: { type: 'value', axisLabel: { color: '#5a6785' }, splitLine: { lineStyle: { color: '#e6eaf2' } } },
    series: [{ type: 'bar', data: hist.map(r => Number(r.cnt)), barWidth: '72%', itemStyle: { color: '#4f5df0', borderRadius: [5, 5, 0, 0] } }]
  })
}

function renderContrib(r) {
  if (!r) return
  setChart(contribRef.value, {
    backgroundColor: 'transparent',
    grid: { left: 92, right: 36, top: 8, bottom: 18 },
    tooltip: { trigger: 'axis', axisPointer: { type: 'shadow' } },
    xAxis: { type: 'value', max: Math.max(0.7, Number(r.user_risk_score) * 1.25), axisLabel: { color: '#5a6785' }, splitLine: { lineStyle: { color: '#e6eaf2' } } },
    yAxis: { type: 'category', data: ['Activity', 'RatingPattern', 'Burst', 'Frequency'], axisLabel: { color: '#5a6785', fontSize: 11 } },
    series: [{
      type: 'bar', barWidth: 16,
      data: [Number(r.contrib_activity), Number(r.contrib_rating_pattern), Number(r.contrib_burst), Number(r.contrib_frequency)],
      itemStyle: { color: '#4f5df0', borderRadius: [0, 5, 5, 0] },
      label: { show: true, position: 'right', color: '#1a2236', formatter: p => p.value.toFixed(3) }
    }]
  })
}

async function loadList() {
  const params = { level: level.value, limit: 30 }
  if (minReviews.value) params.minReviews = minReviews.value
  items.value = arr(await api.usersAnomaly(params))
  focus.value = sortedItems.value[0] || null
  renderContrib(focus.value)
}

async function openDetail(r) {
  focus.value = r
  renderContrib(r)
  drawer.value = true
  detailProfile.value = {}
  timeline.value = []
  try {
    const d = await api.usersDetail(r.user_id)
    detailProfile.value = d.profile || {}
    timeline.value = arr(d.timeline)
  } catch (e) { /* 明细失败不阻塞主页面 */ }
}

async function copyId(id) {
  try { await navigator.clipboard.writeText(id) } catch (e) { /* 忽略剪贴板限制 */ }
}

onMounted(async () => {
  try {
    ov.value = await api.usersOverview()
    await loadList()
    await nextTick()
    renderCharts()
  } catch (e) { /* 接口报错由页面空态体现 */ }
})
</script>

<style scoped>
.user-page { display: flex; flex-direction: column; gap: 14px; }
.page-head { display: flex; justify-content: space-between; align-items: center; }
.page-head h2 { margin: 0; font-size: 20px; }
.sub { font-size: 12px; color: var(--text-3); margin-top: 4px; }
.scope-badge { font-size: 11.5px; color: var(--amber); background: rgba(245,158,11,.10); border: 1px solid rgba(245,158,11,.28); padding: 4px 12px; border-radius: 999px; }
.notice { background: #fffbeb; border: 1px solid #fde68a; color: #92400e; border-radius: 10px; padding: 10px 14px; font-size: 12px; line-height: 1.7; }
.kpis { display: grid; grid-template-columns: repeat(4, 1fr); gap: 12px; }
.kpi { background: var(--panel); border: 1px solid var(--border); border-radius: var(--radius); padding: 14px 16px; box-shadow: var(--shadow); }
.kpi-label { font-size: 12px; color: var(--text-2); }
.kpi-val { font-size: 26px; font-weight: 750; margin: 6px 0 2px; color: var(--text); }
.kpi-val.accent { color: var(--brand); }
.kpi-val.red { color: var(--red); }
.kpi-val.dim { color: var(--text-3); }
.kpi-sub { font-size: 11px; color: var(--text-3); }
.section-title { font-size: 14px; font-weight: 700; color: var(--text); margin-top: 4px; padding-left: 2px; }
.row3 { display: grid; grid-template-columns: repeat(3, 1fr); gap: 14px; }
.row { display: grid; grid-template-columns: 1.25fr 1fr; gap: 14px; }
.chart { height: 240px; }
.chart-sm { height: 170px; }
.panel h3 { font-size: 14px; margin: 0 0 10px; display: flex; align-items: baseline; gap: 8px; }
.hint-inline { font-size: 11px; font-weight: 400; color: var(--text-3); }
.evidence-grid { display: grid; grid-template-columns: repeat(4, 1fr); gap: 10px; }
.ev-card { border: 1px solid var(--border); border-radius: 10px; padding: 10px 12px; background: var(--panel-2); }
.ev-card.insufficient { border-left: 3px solid #cbd5e1; }
.ev-card.low_confidence { border-left: 3px solid #3b82f6; }
.ev-card.preliminary { border-left: 3px solid #f59e0b; }
.ev-card.reliable { border-left: 3px solid #10b981; }
.ev-name { font-size: 12px; font-weight: 700; }
.ev-cnt { font-size: 20px; font-weight: 750; margin: 4px 0; }
.ev-cnt small { font-size: 11px; font-weight: 400; color: var(--text-3); }
.ev-meta, .ev-pct { font-size: 11px; color: var(--text-3); }
.feat-grid { display: grid; grid-template-columns: repeat(4, 1fr); gap: 12px; }
.feat-card { background: var(--panel); border: 1px solid var(--border); border-radius: var(--radius); padding: 13px 14px; box-shadow: var(--shadow); }
.feat-top { display: flex; align-items: center; gap: 8px; }
.feat-icon { width: 28px; height: 28px; border-radius: 8px; display: grid; place-items: center; background: rgba(79,93,240,.10); color: var(--brand); font-size: 15px; }
.feat-name { font-size: 13px; font-weight: 700; }
.feat-desc { font-size: 11px; color: var(--text-3); margin: 8px 0 10px; min-height: 30px; }
.feat-bar { height: 6px; background: var(--bg-soft); border-radius: 999px; overflow: hidden; }
.feat-fill { height: 100%; background: var(--grad); border-radius: 999px; }
.feat-foot { display: flex; justify-content: space-between; font-size: 11px; color: var(--text-2); margin-top: 8px; }
.formula { background: var(--panel-2); border: 1px dashed var(--border-strong); border-radius: 9px; padding: 10px 12px; font-family: var(--mono); font-size: 12px; color: var(--brand); margin-bottom: 10px; }
.model-note { font-size: 11.5px; color: var(--text-2); line-height: 1.7; margin-top: 10px; }
.mini { font-size: 11.5px; }
.mini th, .mini td { padding: 6px 8px; }
.focus-id { display: flex; align-items: center; gap: 8px; }
.focus-meta { font-size: 11.5px; color: var(--text-2); margin: 8px 0; }
.focus-rule { font-size: 11.5px; color: var(--text-2); background: var(--panel-2); border-radius: 8px; padding: 8px 10px; line-height: 1.6; }
.filters { display: flex; align-items: center; gap: 12px; flex-wrap: wrap; margin-bottom: 10px; font-size: 12px; color: var(--text-2); }
.filters select { margin-left: 6px; padding: 4px 8px; border: 1px solid var(--border); border-radius: 7px; background: var(--panel); }
.btn { padding: 5px 12px; border: 1px solid var(--border-strong); border-radius: 7px; background: var(--panel); cursor: pointer; }
.result-cnt { margin-left: auto; font-size: 11px; color: var(--text-3); }
.table-wrap { overflow-x: auto; }
table { width: 100%; font-size: 12px; }
.uid { cursor: pointer; }
.uid:hover { color: var(--brand); }
.copy { font-size: 10px; color: var(--text-3); }
.rules { max-width: 240px; }
.ev-tag { font-size: 10.5px; padding: 2px 7px; border-radius: 999px; background: #eef1f8; color: var(--text-2); white-space: nowrap; }
.ev-tag.insufficient { background: #f1f5f9; color: #64748b; }
.ev-tag.low_confidence { background: #eff6ff; color: #2563eb; }
.ev-tag.preliminary { background: #fffbeb; color: #d97706; }
.ev-tag.reliable { background: #ecfdf5; color: #059669; }
tr.active { background: rgba(79,93,240,.05); }
.link-btn { border: none; background: none; color: var(--brand); cursor: pointer; font-size: 11.5px; padding: 0; }
.foot-note { font-size: 11px; color: var(--text-3); margin-top: 8px; }
.empty { color: var(--text-3); font-size: 12px; padding: 20px; text-align: center; }
.drawer-mask { position: fixed; inset: 0; z-index: 50; background: rgba(15,23,42,.35); display: flex; justify-content: flex-end; }
.drawer { width: min(640px, 94vw); height: 100%; background: var(--panel); box-shadow: var(--shadow-lg); display: flex; flex-direction: column; }
.drawer-head { display: flex; justify-content: space-between; align-items: flex-start; padding: 18px 20px; border-bottom: 1px solid var(--border); }
.drawer-head h3 { margin: 0 0 6px; font-size: 16px; }
.drawer-id { font-size: 12px; color: var(--text-2); }
.close { border: none; background: none; font-size: 18px; cursor: pointer; color: var(--text-2); }
.drawer-body { padding: 16px 20px; overflow: auto; font-size: 12px; }
.drawer-tags { display: flex; align-items: center; gap: 8px; margin-bottom: 12px; }
.calc-box, .rule-box { background: var(--panel-2); border: 1px solid var(--border); border-radius: 10px; padding: 10px 12px; line-height: 1.8; margin-bottom: 10px; }
.calc-title { font-weight: 700; margin-bottom: 6px; }
.calc-parts { display: grid; grid-template-columns: 1fr 1fr; gap: 2px 10px; color: var(--text-2); margin-top: 4px; }
.timeline { display: flex; flex-direction: column; gap: 8px; }
.tl-item { border: 1px solid var(--border); border-radius: 9px; padding: 9px 11px; }
.tl-head { display: flex; gap: 12px; align-items: center; font-size: 11.5px; color: var(--text-2); }
.stars { color: var(--amber); font-weight: 700; }
.gap { color: var(--brand); }
.tl-prod { font-size: 12px; font-weight: 650; margin: 5px 0 3px; }
.tl-text { font-size: 11.5px; color: var(--text-3); }
@media (max-width: 1100px) {
  .kpis, .feat-grid, .evidence-grid { grid-template-columns: repeat(2, 1fr); }
  .row3, .row { grid-template-columns: 1fr; }
}
</style>
