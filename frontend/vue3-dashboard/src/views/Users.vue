<template>
  <div class="user-page">
    <!-- 渐变页头 -->
    <div class="hero">
      <div class="hero-glow"></div>
      <div class="hero-main">
        <div class="hero-eyebrow">USER BEHAVIOR RISK · 行为特征风险识别</div>
        <h2>用户异常行为分析</h2>
        <div class="hero-sub">基于评论频率、突发性、评分模式与跨商品广度的四维行为画像 · 历史数据回放 · 无真实标签口径</div>
      </div>
      <div class="hero-actions">
        <a class="export-btn" href="/api/report/users.csv">导出用户 CSV</a>
        <span class="hero-badge">◇ 无真实标签口径</span>
      </div>
    </div>

    <div class="notice">
      <span class="notice-icon">i</span>
      <div><strong>口径说明：</strong>本模块识别的是<strong>行为异常候选线索</strong>，不是“刷评用户认定”。
        数据集中没有真实刷评标签，因此不能计算真实识别准确率；五星评价集中或短时间评论增多只是行为线索，
        需结合评论内容、商品与人工抽样复核。评论数仅 1～2 条的用户标记为<strong>证据不足</strong>，不参与可靠风险判定。</div>
    </div>

    <!-- KPI 指标卡 -->
    <div class="kpis">
      <div class="kpi k-blue">
        <div class="kpi-top"><span class="kpi-label">分析用户数</span><span class="kpi-icon">◉</span></div>
        <div class="kpi-val">{{ n(ov.total_users) }}</div>
        <div class="kpi-sub">全量用户行为画像</div>
        <div class="kpi-bar"><div class="kpi-fill" style="width:100%"></div></div>
      </div>
      <div class="kpi k-indigo">
        <div class="kpi-top"><span class="kpi-label">异常候选用户</span><span class="kpi-icon">⚑</span></div>
        <div class="kpi-val">{{ n(ov.anomaly_candidates) }}</div>
        <div class="kpi-sub">低 / 中 / 风险合计（可评估）· 占可评估 {{ pct(ov.anomaly_candidates, evalTotal) }}%</div>
        <div class="kpi-bar"><div class="kpi-fill" :style="{ width: barPct(ov.anomaly_candidates, evalTotal) }"></div></div>
      </div>
      <div class="kpi k-red">
        <div class="kpi-top"><span class="kpi-label">高风险用户</span><span class="kpi-icon">▲</span></div>
        <div class="kpi-val">{{ n(ov.high_risk_users) }}</div>
        <div class="kpi-sub">风险分 ≥ 0.70 且样本充分</div>
        <div class="kpi-bar"><div class="kpi-fill" :style="{ width: barPct(ov.high_risk_users, evalTotal) }"></div></div>
      </div>
      <div class="kpi k-slate">
        <div class="kpi-top"><span class="kpi-label">证据不足用户</span><span class="kpi-icon">◇</span></div>
        <div class="kpi-val">{{ n(ov.insufficient_users) }}</div>
        <div class="kpi-sub">仅 1～2 条评论，不判定风险 · 占全量 {{ pct(ov.insufficient_users, ov.total_users) }}%</div>
        <div class="kpi-bar"><div class="kpi-fill" :style="{ width: barPct(ov.insufficient_users, ov.total_users) }"></div></div>
      </div>
    </div>

    <!-- 风险等级与分数分布 -->
    <div class="section-title"><span class="st-bar"></span>风险等级与分数分布<span class="st-pill">样本充分性校正后</span></div>
    <div class="row3">
      <div class="panel chart-panel">
        <div class="panel-head">
          <h3>风险等级占比</h3>
          <div class="seg">
            <button :class="{ on: donutMode === 'eval' }" @click="donutMode = 'eval'; renderCharts()">可评估</button>
            <button :class="{ on: donutMode === 'all' }" @click="donutMode = 'all'; renderCharts()">全量</button>
          </div>
        </div>
        <div ref="donutRef" class="chart-donut"></div>
        <div class="donut-legend">
          <div v-for="d in donutRows" :key="d.key" class="dl-item">
            <span class="dl-dot" :style="{ background: d.color }"></span>
            <span class="dl-name">{{ d.name }}</span>
            <span class="dl-pct">{{ d.pct }}%</span>
            <span class="dl-cnt">{{ n(d.cnt) }}</span>
          </div>
        </div>
      </div>
      <div class="panel chart-panel">
        <div class="panel-head"><h3>异常候选分布（放大低 / 中 / 高）</h3><span class="mini-badge">人数</span></div>
        <div ref="candRef" class="chart"></div>
        <div class="chart-foot">等级阈值：低风险 ≥ 0.40 · 中风险 ≥ 0.55 · 高风险 ≥ 0.70</div>
      </div>
      <div class="panel chart-panel">
        <div class="panel-head"><h3>风险分数分布（不含证据不足）</h3><span class="mini-badge">{{ n(evalTotal) }} 人</span></div>
        <div ref="histRef" class="chart"></div>
        <div class="chart-foot">
          <span><i class="sw" style="background:#4f5df0"></i>&lt; 0.40 正常</span>
          <span><i class="sw" style="background:#f59e0b"></i>0.40～0.55 低</span>
          <span><i class="sw" style="background:#ef4444"></i>≥ 0.55 中/高</span>
        </div>
      </div>
    </div>

    <!-- 样本充分性分层 -->
    <div class="panel">
      <div class="panel-head"><h3>样本充分性分层</h3><span class="mini-badge">置信权重 × 原始分 = 最终风险分</span></div>
      <div class="evidence-grid">
        <div v-for="t in evidenceTiers" :key="t.key" class="ev-card" :class="t.key">
          <div class="ev-top"><span class="ev-name">{{ t.label }}</span><span class="ev-weight">w = {{ t.w }}</span></div>
          <div class="ev-cnt">{{ n(evMap[t.key] ? evMap[t.key].cnt : 0) }} <small>人</small></div>
          <div class="ev-bar"><div class="ev-fill" :style="{ width: barPct(evMap[t.key] ? evMap[t.key].cnt : 0, ov.total_users) }"></div></div>
          <div class="ev-meta">{{ t.rule }} · <b>{{ evMap[t.key] ? evMap[t.key].pct : '0' }}%</b> 的用户</div>
        </div>
      </div>
    </div>

    <!-- 异常行为特征分析 -->
    <div class="section-title"><span class="st-bar"></span>异常行为特征分析<span class="st-pill">四维得分 + 规则命中</span></div>
    <div class="feat-layout">
      <div class="feat-grid">
        <div v-for="f in featureCards" :key="f.key" class="feat-card">
          <div class="feat-top"><span class="feat-icon" :class="f.key">{{ f.icon }}</span><span class="feat-name">{{ f.title }}</span></div>
          <div class="feat-desc">{{ f.desc }}</div>
          <div class="feat-bar"><div class="feat-fill" :class="f.key" :style="{ width: Math.round((f.avg || 0) * 100) + '%' }"></div></div>
          <div class="feat-foot"><span>平均得分 <b>{{ fmt(f.avg) }}</b></span><span>规则命中 <b>{{ n(ruleMap[f.rule] || 0) }}</b> 人</span></div>
        </div>
      </div>
      <div class="panel feat-charts">
        <div class="panel-head"><h3>四维特征画像与规则命中</h3><span class="mini-badge">可评估用户</span></div>
        <div ref="radarRef" class="chart-radar"></div>
        <div ref="ruleRef" class="chart-rule"></div>
      </div>
    </div>

    <!-- 模型说明与因素贡献 -->
    <div class="section-title"><span class="st-bar"></span>风险评估模型说明与因素贡献</div>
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

    <!-- 候选明细表 -->
    <div class="panel">
      <div class="panel-head">
        <h3>异常候选用户明细</h3>
        <span class="hint-inline">按风险分排序，默认排除证据不足用户；点击“行为证据”查看评论时间线与四维贡献</span>
      </div>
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
      <div class="foot-note">提示：点击用户 ID 可进入用户画像详情；“证据不足”用户不参与可靠风险排序，仅在选择该筛选时展示示例。</div>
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
import { ref, computed, onMounted, onUnmounted, nextTick } from 'vue'
import * as echarts from 'echarts'
import api from '../api.js'
import { reasonText, evText, userLvText } from '../labels.js'

const ov = ref({})
const items = ref([])
const level = ref('all')
const minReviews = ref('')
const sortBy = ref('risk')
const donutMode = ref('eval')
const focus = ref(null)
const drawer = ref(false)
const detailProfile = ref({})
const timeline = ref([])
const donutRef = ref(null)
const candRef = ref(null)
const histRef = ref(null)
const radarRef = ref(null)
const ruleRef = ref(null)
const contribRef = ref(null)

const fmt = (v) => { const x = Number(v); return Number.isFinite(x) ? x.toFixed(3) : (v ?? '—') }
const n = (v) => Number(v || 0).toLocaleString('zh-CN')
const arr = (d) => Array.isArray(d) ? d : []
const shortId = (v) => v ? (v.length > 14 ? v.slice(0, 12) + '…' : v) : ''
const ruleText = (v) => v ? String(v) : ''
const pct = (a, b) => { const x = Number(b || 0); return x > 0 ? (100 * Number(a || 0) / x).toFixed(2) : '0.00' }
const barPct = (a, b) => Math.min(100, Math.max(0, Number(pct(a, b)))) + '%'

const labelMap = { normal: '正常', low: '低风险', medium: '中风险', high: '高风险', insufficient: '证据不足' }
const colorMap = { normal: '#10b981', low: '#3b82f6', medium: '#f59e0b', high: '#ef4444', insufficient: '#cbd5e1' }
const ruleLabel = {
  burst_reviews: '短时密集评论', wide_coverage: '跨商品覆盖广', high_frequency: '评论频率高',
  extreme_rating_pattern: '极端评分模式', high_24h_burst: '24h 集中≥5 条', composite_high: '综合分≥0.60'
}

const levelDist = computed(() => arr(ov.value.level_dist))
const evalTotal = computed(() => levelDist.value.filter(r => r.anomaly_level !== 'insufficient')
  .reduce((s, r) => s + Number(r.cnt || 0), 0))
const donutRows = computed(() => {
  const rows = donutMode.value === 'eval'
    ? levelDist.value.filter(r => r.anomaly_level !== 'insufficient')
    : levelDist.value
  const tot = rows.reduce((s, r) => s + Number(r.cnt || 0), 0)
  return rows.map(r => ({
    key: r.anomaly_level, name: labelMap[r.anomaly_level] || r.anomaly_level,
    cnt: Number(r.cnt || 0), color: colorMap[r.anomaly_level] || '#888',
    pct: tot > 0 ? (100 * Number(r.cnt || 0) / tot).toFixed(2) : '0.00'
  }))
})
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
  const rows = donutRows.value
  const tot = rows.reduce((s, r) => s + r.cnt, 0)
  setChart(donutRef.value, {
    backgroundColor: 'transparent',
    tooltip: { trigger: 'item', formatter: p => `${p.name}<br/>${Number(p.value).toLocaleString()} 人（${p.percent}%）` },
    graphic: [
      { type: 'text', left: 'center', top: '40%', style: { text: n(tot), fill: '#1a2236', font: '800 22px Inter, sans-serif', textAlign: 'center' } },
      { type: 'text', left: 'center', top: '56%', style: { text: donutMode.value === 'eval' ? '可评估用户' : '全量用户', fill: '#8b97ad', font: '11px Inter, sans-serif', textAlign: 'center' } }
    ],
    series: [{
      type: 'pie', radius: ['58%', '80%'], center: ['50%', '50%'],
      label: { show: false }, labelLine: { show: false },
      itemStyle: { borderColor: '#fff', borderWidth: 2, borderRadius: 5 },
      emphasis: { scaleSize: 5 },
      data: rows.map(r => ({ name: r.name, value: r.cnt, itemStyle: { color: r.color } }))
    }]
  })

  const cand = levelDist.value.filter(r => ['high', 'medium', 'low'].includes(r.anomaly_level))
  const candMax = Math.max(4, ...cand.map(r => Number(r.cnt || 0))) * 1.3
  setChart(candRef.value, {
    backgroundColor: 'transparent',
    grid: { left: 62, right: 64, top: 16, bottom: 24 },
    tooltip: { trigger: 'axis', axisPointer: { type: 'shadow' }, formatter: ps => `${ps[0].name}：<b>${ps[0].value} 人</b>` },
    xAxis: { type: 'value', max: candMax, axisLabel: { color: '#8b97ad', fontSize: 10 }, splitLine: { lineStyle: { color: '#eef1f8' } } },
    yAxis: { type: 'category', data: cand.map(r => labelMap[r.anomaly_level]), axisLine: { show: false }, axisTick: { show: false }, axisLabel: { color: '#5a6785', fontSize: 11 } },
    series: [{
      type: 'bar', barWidth: 20, showBackground: true, backgroundStyle: { color: '#f1f4fb', borderRadius: 6 },
      data: cand.map(r => {
        const c = colorMap[r.anomaly_level]
        return { value: Number(r.cnt), itemStyle: { color: { type: 'linear', x: 0, y: 0, x2: 1, y2: 0, colorStops: [{ offset: 0, color: c }, { offset: 1, color: c === '#3b82f6' ? '#60a5fa' : c === '#f59e0b' ? '#fbbf24' : '#f87171' }] }, borderRadius: [0, 6, 6, 0] } }
      }),
      label: { show: true, position: 'right', color: '#1a2236', fontWeight: 600, formatter: p => `${p.value} 人` }
    }]
  })

  const hist = arr(ov.value.score_hist)
  const histColors = hist.map(r => {
    const low = parseFloat(String(r.bucket).split('~')[0]) || 0
    if (low < 0.40) return '#4f5df0'
    if (low < 0.55) return '#f59e0b'
    return '#ef4444'
  })
  setChart(histRef.value, {
    backgroundColor: 'transparent',
    grid: { left: 38, right: 14, top: 22, bottom: 44 },
    tooltip: { trigger: 'axis', axisPointer: { type: 'shadow' } },
    xAxis: { type: 'category', data: hist.map(r => r.bucket), axisLine: { color: '#e6eaf2' }, axisTick: { show: false }, axisLabel: { color: '#8b97ad', rotate: 35, fontSize: 9 } },
    yAxis: { type: 'value', axisLabel: { color: '#8b97ad', fontSize: 10 }, splitLine: { lineStyle: { color: '#eef1f8' } } },
    series: [
      { type: 'bar', data: hist.map((r, i) => ({ value: Number(r.cnt), itemStyle: { color: histColors[i], borderRadius: [5, 5, 0, 0] } })), barWidth: '62%', z: 2 },
      { type: 'line', smooth: true, symbol: 'circle', symbolSize: 5, data: hist.map(r => Number(r.cnt)), lineStyle: { color: '#06b6d4', width: 2 }, itemStyle: { color: '#06b6d4' }, z: 3 }
    ]
  })

  const f = arr(ov.value.feature_stats)[0] || {}
  setChart(radarRef.value, {
    backgroundColor: 'transparent',
    tooltip: {},
    radar: {
      radius: '66%', center: ['50%', '52%'], splitNumber: 4,
      indicator: [
        { name: 'Burst 突发', max: 1 }, { name: 'Rating 评分', max: 1 },
        { name: 'Frequency 频率', max: 1 }, { name: 'Activity 跨商品', max: 1 }
      ],
      axisName: { color: '#5a6785', fontSize: 10 },
      splitLine: { lineStyle: { color: '#e6eaf2' } },
      splitArea: { areaStyle: { color: ['rgba(79,93,240,.03)', 'rgba(255,255,255,0)'] } },
      axisLine: { lineStyle: { color: '#e6eaf2' } }
    },
    series: [{
      type: 'radar', symbolSize: 4,
      data: [{ value: [Number(f.avg_burst || 0), Number(f.avg_rating_pattern || 0), Number(f.avg_frequency || 0), Number(f.avg_activity || 0)], name: '平均得分',
        lineStyle: { color: '#4f5df0', width: 2 }, itemStyle: { color: '#4f5df0' },
        areaStyle: { color: { type: 'radial', colorStops: [{ offset: 0, color: 'rgba(79,93,240,.30)' }, { offset: 1, color: 'rgba(59,130,246,.08)' }] } } }]
    }]
  })

  const rules = arr(ov.value.rule_hits).slice().sort((a, b) => Number(b.cnt || 0) - Number(a.cnt || 0))
  setChart(ruleRef.value, {
    backgroundColor: 'transparent',
    grid: { left: 98, right: 40, top: 6, bottom: 18 },
    tooltip: { trigger: 'axis', axisPointer: { type: 'shadow' }, formatter: ps => `${ps[0].name}：<b>${ps[0].value} 人</b>` },
    xAxis: { type: 'value', axisLabel: { color: '#8b97ad', fontSize: 9 }, splitLine: { lineStyle: { color: '#eef1f8' } } },
    yAxis: { type: 'category', inverse: true, data: rules.map(r => ruleLabel[r.rule] || r.rule), axisLine: { show: false }, axisTick: { show: false }, axisLabel: { color: '#5a6785', fontSize: 10 } },
    series: [{
      type: 'bar', barWidth: 11,
      data: rules.map((r, i) => ({ value: Number(r.cnt || 0), itemStyle: { color: i < 2 ? '#4f5df0' : '#93a4f7', borderRadius: [0, 4, 4, 0] } })),
      label: { show: true, position: 'right', color: '#5a6785', fontSize: 10 }
    }]
  })
}

async function renderContrib(r) {
  if (!r) return
  if (!contribRef.value) { await nextTick(); if (!contribRef.value) return }
  setChart(contribRef.value, {
    backgroundColor: 'transparent',
    grid: { left: 92, right: 42, top: 8, bottom: 18 },
    tooltip: { trigger: 'axis', axisPointer: { type: 'shadow' } },
    xAxis: { type: 'value', max: Math.max(0.7, Number(r.user_risk_score) * 1.25), axisLabel: { color: '#8b97ad', fontSize: 10 }, splitLine: { lineStyle: { color: '#eef1f8' } } },
    yAxis: { type: 'category', data: ['Activity', 'RatingPattern', 'Burst', 'Frequency'], axisLine: { show: false }, axisTick: { show: false }, axisLabel: { color: '#5a6785', fontSize: 11 } },
    series: [{
      type: 'bar', barWidth: 16, showBackground: true, backgroundStyle: { color: '#f1f4fb', borderRadius: 6 },
      data: [Number(r.contrib_activity), Number(r.contrib_rating_pattern), Number(r.contrib_burst), Number(r.contrib_frequency)],
      itemStyle: { color: { type: 'linear', x: 0, y: 0, x2: 1, y2: 0, colorStops: [{ offset: 0, color: '#4f5df0' }, { offset: 1, color: '#3b82f6' }] }, borderRadius: [0, 5, 5, 0] },
      label: { show: true, position: 'right', color: '#1a2236', formatter: p => p.value.toFixed(3) }
    }]
  })
}

const onResize = () => [donutRef, candRef, histRef, radarRef, ruleRef, contribRef].forEach(r => {
  const el = r.value
  if (el) { const inst = echarts.getInstanceByDom(el); if (inst) inst.resize() }
})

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
  window.addEventListener('resize', onResize)
  try {
    ov.value = await api.usersOverview()
    await loadList()
    await nextTick()
    renderCharts()
  } catch (e) { /* 接口报错由页面空态体现 */ }
})
onUnmounted(() => window.removeEventListener('resize', onResize))
</script>

<style scoped>
.user-page { display: flex; flex-direction: column; gap: 14px; }
.hero {
  position: relative; overflow: hidden; border-radius: 16px; padding: 20px 24px;
  background: linear-gradient(120deg, #3546d8 0%, #4f5df0 48%, #3b82f6 100%);
  color: #fff; display: flex; justify-content: space-between; align-items: center; gap: 16px;
  box-shadow: 0 10px 28px rgba(79, 93, 240, .24);
}
.hero-glow {
  position: absolute; right: -60px; top: -120px; width: 360px; height: 360px; border-radius: 50%;
  background: radial-gradient(circle, rgba(255,255,255,.24), transparent 65%); pointer-events: none;
}
.hero-main, .hero-actions { position: relative; z-index: 1; }
.hero-eyebrow { font-size: 10.5px; letter-spacing: 1.4px; opacity: .82; font-weight: 650; }
.hero h2 { color: #fff; margin: 5px 0 4px; font-size: 22px; }
.hero-sub { font-size: 12px; opacity: .88; }
.hero-actions { display: flex; align-items: center; gap: 10px; flex-shrink: 0; }
.export-btn {
  text-decoration: none; background: rgba(255,255,255,.96); color: #3b48d6;
  padding: 8px 14px; border-radius: 9px; font-size: 12px; font-weight: 700;
  box-shadow: 0 3px 10px rgba(15,23,42,.12); transition: transform .15s;
}
.export-btn:hover { transform: translateY(-1px); }
.hero-badge {
  font-size: 11px; font-weight: 650; color: #fff; padding: 6px 12px; border-radius: 999px;
  background: rgba(255,255,255,.16); border: 1px solid rgba(255,255,255,.32);
}
.notice {
  background: linear-gradient(90deg, #fffbeb, #fffdf5);
  border: 1px solid #fde68a; border-left: 4px solid #f59e0b;
  color: #92400e; border-radius: 11px; padding: 10px 14px;
  font-size: 12px; line-height: 1.7; display: flex; gap: 10px; align-items: flex-start;
}
.notice-icon {
  width: 18px; height: 18px; border-radius: 50%; background: #f59e0b; color: #fff;
  display: inline-grid; place-items: center; font-size: 11px; font-weight: 800; flex-shrink: 0; margin-top: 2px;
}
.kpis { display: grid; grid-template-columns: repeat(4, 1fr); gap: 12px; }
.kpi {
  background: var(--panel); border: 1px solid var(--border); border-radius: var(--radius);
  padding: 14px 16px 12px; box-shadow: var(--shadow); position: relative; overflow: hidden;
  transition: transform .18s, box-shadow .18s;
}
.kpi:hover { transform: translateY(-2px); box-shadow: var(--shadow-lg); }
.kpi::before { content: ""; position: absolute; left: 0; top: 0; bottom: 0; width: 3px; }
.kpi.k-blue::before { background: linear-gradient(180deg, #3b82f6, #06b6d4); }
.kpi.k-indigo::before { background: linear-gradient(180deg, #4f5df0, #8b5cf6); }
.kpi.k-red::before { background: linear-gradient(180deg, #ef4444, #f97316); }
.kpi.k-slate::before { background: linear-gradient(180deg, #94a3b8, #cbd5e1); }
.kpi-top { display: flex; justify-content: space-between; align-items: center; }
.kpi-label { font-size: 12px; color: var(--text-2); font-weight: 600; }
.kpi-icon { width: 26px; height: 26px; border-radius: 8px; display: grid; place-items: center; font-size: 13px; }
.k-blue .kpi-icon { background: #eff6ff; color: #3b82f6; }
.k-indigo .kpi-icon { background: #eef0ff; color: #4f5df0; }
.k-red .kpi-icon { background: #fef2f2; color: #ef4444; }
.k-slate .kpi-icon { background: #f1f5f9; color: #64748b; }
.kpi-val { font-size: 27px; font-weight: 800; margin: 6px 0 2px; color: var(--text); font-variant-numeric: tabular-nums; letter-spacing: -.5px; }
.k-indigo .kpi-val { color: var(--brand); }
.k-red .kpi-val { color: var(--red); }
.k-slate .kpi-val { color: #64748b; }
.kpi-sub { font-size: 11px; color: var(--text-3); min-height: 16px; }
.kpi-bar { height: 4px; border-radius: 999px; background: var(--bg-soft); margin-top: 10px; overflow: hidden; }
.kpi-fill { height: 100%; border-radius: 999px; transition: width .5s; }
.k-blue .kpi-fill { background: linear-gradient(90deg, #3b82f6, #06b6d4); }
.k-indigo .kpi-fill { background: linear-gradient(90deg, #4f5df0, #8b5cf6); }
.k-red .kpi-fill { background: linear-gradient(90deg, #ef4444, #f97316); }
.k-slate .kpi-fill { background: linear-gradient(90deg, #94a3b8, #cbd5e1); }
.section-title { font-size: 15px; font-weight: 750; color: var(--text); margin-top: 4px; display: flex; align-items: center; gap: 9px; }
.st-bar { width: 4px; height: 16px; border-radius: 3px; background: var(--grad); }
.st-pill { font-size: 10.5px; font-weight: 600; color: var(--brand); background: rgba(79,93,240,.09); border: 1px solid rgba(79,93,240,.18); padding: 2px 9px; border-radius: 999px; }
.row3 { display: grid; grid-template-columns: repeat(3, 1fr); gap: 14px; }
.row { display: grid; grid-template-columns: 1.25fr 1fr; gap: 14px; }
.chart-panel { display: flex; flex-direction: column; margin-bottom: 0; }
.panel-head { display: flex; justify-content: space-between; align-items: center; gap: 8px; margin-bottom: 8px; flex-wrap: wrap; }
.panel h3 { margin: 0; font-size: 13.5px; }
.mini-badge { font-size: 10.5px; color: var(--text-3); background: var(--bg-soft); padding: 3px 9px; border-radius: 999px; }
.seg { display: inline-flex; background: var(--bg-soft); border-radius: 8px; padding: 2px; }
.seg button { border: none; background: transparent; padding: 3px 9px; font-size: 11px; border-radius: 6px; color: var(--text-2); box-shadow: none; }
.seg button:hover { transform: none; color: var(--brand); background: transparent; }
.seg button.on { background: #fff; color: var(--brand); font-weight: 700; box-shadow: 0 1px 4px rgba(16,24,40,.10); }
.chart-donut { height: 175px; }
.donut-legend { display: grid; grid-template-columns: 1fr 1fr; gap: 4px 10px; margin-top: 4px; }
.dl-item { display: flex; align-items: center; gap: 5px; font-size: 10.5px; color: var(--text-2); }
.dl-dot { width: 8px; height: 8px; border-radius: 3px; flex-shrink: 0; }
.dl-name { flex: 1; }
.dl-pct { font-weight: 700; color: var(--text); font-variant-numeric: tabular-nums; }
.dl-cnt { color: var(--text-3); min-width: 42px; text-align: right; font-variant-numeric: tabular-nums; }
.chart { height: 226px; }
.chart-foot { display: flex; gap: 12px; flex-wrap: wrap; font-size: 10px; color: var(--text-3); margin-top: 6px; border-top: 1px dashed var(--border); padding-top: 8px; }
.chart-foot span { display: inline-flex; align-items: center; gap: 4px; }
.sw { width: 8px; height: 8px; border-radius: 2px; display: inline-block; }
.evidence-grid { display: grid; grid-template-columns: repeat(4, 1fr); gap: 10px; }
.ev-card { border: 1px solid var(--border); border-radius: 11px; padding: 11px 13px; background: var(--panel-2); }
.ev-card.insufficient { border-left: 3px solid #cbd5e1; }
.ev-card.low_confidence { border-left: 3px solid #3b82f6; }
.ev-card.preliminary { border-left: 3px solid #f59e0b; }
.ev-card.reliable { border-left: 3px solid #10b981; }
.ev-top { display: flex; justify-content: space-between; align-items: center; }
.ev-name { font-size: 12px; font-weight: 700; }
.ev-weight { font-family: var(--mono); font-size: 10px; color: var(--brand); background: rgba(79,93,240,.09); padding: 2px 6px; border-radius: 5px; }
.ev-cnt { font-size: 20px; font-weight: 800; margin: 5px 0; font-variant-numeric: tabular-nums; }
.ev-cnt small { font-size: 11px; font-weight: 400; color: var(--text-3); }
.ev-bar { height: 5px; background: #e9edf6; border-radius: 999px; overflow: hidden; }
.ev-fill { height: 100%; border-radius: 999px; background: var(--grad); }
.ev-meta { font-size: 11px; color: var(--text-3); margin-top: 7px; }
.feat-layout { display: grid; grid-template-columns: 1.25fr 1fr; gap: 14px; }
.feat-grid { display: grid; grid-template-columns: repeat(2, 1fr); gap: 10px; }
.feat-card { background: var(--panel); border: 1px solid var(--border); border-radius: var(--radius); padding: 12px 14px; box-shadow: var(--shadow); }
.feat-top { display: flex; align-items: center; gap: 8px; }
.feat-icon { width: 28px; height: 28px; border-radius: 8px; display: grid; place-items: center; font-size: 14px; }
.feat-icon.burst { background: #fffbeb; color: #f59e0b; }
.feat-icon.rating { background: #fef2f2; color: #ef4444; }
.feat-icon.freq { background: #eef0ff; color: #4f5df0; }
.feat-icon.act { background: #ecfeff; color: #06b6d4; }
.feat-name { font-size: 12.5px; font-weight: 700; }
.feat-desc { font-size: 11px; color: var(--text-3); margin: 7px 0 9px; }
.feat-bar { height: 6px; background: var(--bg-soft); border-radius: 999px; overflow: hidden; }
.feat-fill { height: 100%; border-radius: 999px; }
.feat-fill.burst { background: linear-gradient(90deg, #f59e0b, #fbbf24); }
.feat-fill.rating { background: linear-gradient(90deg, #ef4444, #f87171); }
.feat-fill.freq { background: linear-gradient(90deg, #4f5df0, #818cf8); }
.feat-fill.act { background: linear-gradient(90deg, #06b6d4, #67e8f9); }
.feat-foot { display: flex; justify-content: space-between; font-size: 10.5px; color: var(--text-2); margin-top: 7px; }
.feat-charts { margin-bottom: 0; }
.chart-radar { height: 175px; }
.chart-rule { height: 155px; }
.formula { background: linear-gradient(135deg, #f3f5ff, #eef6ff); border: 1px dashed #b9c3f8; border-radius: 9px; padding: 10px 12px; font-family: var(--mono); font-size: 11.5px; color: var(--brand); margin-bottom: 10px; }
.model-note { font-size: 11.5px; color: var(--text-2); line-height: 1.7; margin-top: 10px; }
.mini { font-size: 11.5px; }
.mini th, .mini td { padding: 6px 8px; }
.focus-id { display: flex; align-items: center; gap: 8px; }
.focus-meta { font-size: 11.5px; color: var(--text-2); margin: 8px 0; }
.focus-rule { font-size: 11.5px; color: var(--text-2); background: var(--panel-2); border-radius: 8px; padding: 8px 10px; line-height: 1.6; }
.chart-sm { height: 170px; }
.hint-inline { font-size: 11px; font-weight: 400; color: var(--text-3); }
.filters { display: flex; align-items: center; gap: 12px; flex-wrap: wrap; margin-bottom: 10px; font-size: 12px; color: var(--text-2); }
.filters select { margin-left: 6px; padding: 4px 8px; border: 1px solid var(--border); border-radius: 7px; background: var(--panel); }
.btn { padding: 5px 12px; border: 1px solid var(--border-strong); border-radius: 7px; background: var(--panel); cursor: pointer; }
.result-cnt { margin-left: auto; font-size: 11px; color: var(--text-3); }
.table-wrap { overflow-x: auto; }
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
.link-btn { border: none; background: none; color: var(--brand); cursor: pointer; font-size: 11.5px; padding: 0; box-shadow: none; }
.link-btn:hover { transform: none; background: none; }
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
@media (max-width: 1200px) {
  .row3 { grid-template-columns: 1fr 1fr; }
  .feat-layout { grid-template-columns: 1fr; }
}
@media (max-width: 900px) {
  .kpis, .evidence-grid { grid-template-columns: repeat(2, 1fr); }
  .row3, .row { grid-template-columns: 1fr; }
  .hero { flex-direction: column; align-items: flex-start; }
}
</style>
