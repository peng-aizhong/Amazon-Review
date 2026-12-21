<template>
  <div>
    <h2>用户—商品关系图</h2>
    <p class="hint">
      把「用户—商品」评论关系连成二部图，用 <strong>Louvain</strong> 找连接紧密的节点群。
      社区可以是纯用户、纯商品，或用户+商品混合。
    </p>

    <div v-if="loading" class="panel loading-box">
      <div class="loading-text">正在加载图分析数据（首次约 10~20 秒，之后走缓存）…</div>
      <div class="loading-bar"><span></span></div>
    </div>
    <div v-else-if="loadError" class="panel loading-box">
      <div class="err">数据加载失败：{{ loadError }}</div>
      <button class="btn-primary" @click="reload">重试</button>
    </div>

    <!-- 关键数字条 -->
    <div v-if="!loading && !loadError">
    <div class="stat-strip">
      <div class="stat"><div class="v">{{ nodeUsers }}</div><div class="k">用户节点</div></div>
      <div class="stat"><div class="v">{{ nodeProducts }}</div><div class="k">商品节点</div></div>
      <div class="stat"><div class="v">{{ edges }}</div><div class="k">评论边</div></div>
      <div class="stat"><div class="v">{{ communities }}</div><div class="k">社区</div></div>
      <div class="stat"><div class="v">{{ avgDegree }}</div><div class="k">平均度</div></div>
      <div class="stat warn"><div class="v">{{ mixedPct }}</div><div class="k">混合社区占比</div></div>
    </div>

    <!-- 核心发现 -->
    <div class="panel finding">
      <h3>核心发现：图太稀疏，Louvain 基本把两类节点拆开了</h3>
      <ul>
        <li>约 <strong>{{ deg1UserPct }}</strong> 的用户只评论过 <strong>1</strong> 个商品（度=1），用户侧几乎连不成网</li>
        <li>41,958 个社区里 <strong>99.6%</strong> 是纯用户或纯商品，真正「用户围着商品」的混合社区只有 <strong>4</strong> 个</li>
        <li>纯商品社区 21,088 个 / 商品 21,160 个 → <strong>几乎每个商品独占一个社区</strong>，说明商品之间缺少「共同评论者」桥梁</li>
      </ul>
      <p class="dim">这不是代码 bug，而是稀疏二部图上的正常退化现象。结论：直接对二部图跑 Louvain 收获有限，需要改造图结构（见文末改进方案）。</p>
    </div>

    <div class="row">
      <div class="panel">
        <h3>用户度分布（评论过几个商品）</h3>
        <div ref="userDegRef" class="chart"></div>
        <p class="dim">96.5% 用户度=1，长尾极短</p>
      </div>
      <div class="panel">
        <h3>商品度分布（被几个人评论）</h3>
        <div ref="prodDegRef" class="chart"></div>
        <p class="dim">商品侧相对更连通，但仍有 1/3 商品只有 1 条边</p>
      </div>
    </div>

    <div class="row">
      <div class="panel">
        <h3>社区构成</h3>
        <div ref="typeRef" class="chart"></div>
        <p class="dim">纯用户 / 纯商品 / 混合三类社区数量</p>
      </div>
      <div class="panel">
        <h3>社区规模分布</h3>
        <div ref="sizeRef" class="chart"></div>
        <p class="dim">63 个千人级大社区，3.6 万个不足 10 人的碎片</p>
      </div>
    </div>

    <!-- 与风险实验联动 -->
    <div class="panel">
      <h3>图拓扑 × 用户风险（和实验四联动）</h3>
      <div class="row">
        <div>
          <div ref="riskDegRef" class="chart-sm"></div>
          <p class="dim">评论 2-3 次的用户平均风险分最高（0.455），比只评 1 次的（0.217）高一倍</p>
        </div>
        <div>
          <div ref="highRiskRef" class="chart-sm"></div>
          <p class="dim">高风险用户平均度 1.76 vs 正常用户 1.02，说明异常账号更倾向「多点撒网」</p>
        </div>
      </div>
    </div>

    <!-- 混合社区 -->
    <div class="panel">
      <h3>用户+商品混合社区（全部 {{ mixedComms.length }} 个）</h3>
      <p class="dim">仅有的「用户围着商品」结构，可对照是否为可疑抱团</p>
      <table>
        <thead><tr>
          <th>社区</th><th>用户数</th><th>商品数</th><th>商品均分</th><th>低评分比例</th><th>解读</th>
        </tr></thead>
        <tbody>
          <tr v-for="(c, i) in mixedComms" :key="'m'+i">
            <td>#{{ short(c.community_id) }}</td>
            <td>{{ c.user_count }}</td>
            <td>{{ c.product_count }}</td>
            <td>{{ fmt(c.avg_product_rating) }}</td>
            <td>{{ fmt(c.low_rating_ratio) }}</td>
            <td class="dim">{{ mixedInterpret(c) }}</td>
          </tr>
        </tbody>
      </table>
      <div v-if="mixedProducts.length" style="margin-top:10px">
        <h3>混合社区里的商品</h3>
        <table>
          <thead><tr><th>社区</th><th>商品名称</th></tr></thead>
          <tbody>
            <tr v-for="(p, i) in mixedProducts" :key="'mp'+i">
              <td>#{{ short(p.community_id) }}</td>
              <td>{{ p.display_name }}</td>
            </tr>
          </tbody>
        </table>
      </div>
      <div v-if="commRisk.length" style="margin-top:10px">
        <h3>含高风险用户最多的社区</h3>
        <table>
          <thead><tr><th>社区</th><th>用户数</th><th>高风险用户数</th><th>风险占比</th></tr></thead>
          <tbody>
            <tr v-for="(r, i) in commRisk" :key="'cr'+i">
              <td>#{{ short(r.community_id) }}</td>
              <td>{{ r.user_cnt }}</td>
              <td class="high-text">{{ r.anom_cnt }}</td>
              <td>{{ pct(r.anom_cnt, r.user_cnt) }}</td>
            </tr>
          </tbody>
        </table>
      </div>
    </div>

    <!-- 最大社区 -->
    <div class="panel">
      <h3>最大的 8 个社区（按节点总数）</h3>
      <table>
        <thead><tr><th>社区</th><th>类型</th><th>用户数</th><th>商品数</th><th>总节点</th></tr></thead>
        <tbody>
          <tr v-for="(c, i) in topComms" :key="'t'+i">
            <td>#{{ short(c.community_id) }}</td>
            <td><span class="tag" :class="commTypeClass(c)">{{ commType(c) }}</span></td>
            <td>{{ c.user_count }}</td>
            <td>{{ c.product_count }}</td>
            <td>{{ c.total_nodes }}</td>
          </tr>
        </tbody>
      </table>
      <p class="dim">最大社区全是「纯用户、0 商品」：这些用户彼此没有商品交集能拉到同一社区，是稀疏图 + Louvain 的典型退化结果。</p>
    </div>

    <!-- 改进方案 -->
    <div class="panel">
      <h3>改进方案（作业结论 / 下一步）</h3>
      <ol class="plan">
        <li><strong>二部图投影</strong>：商品—商品连边（共同评论者 ≥2 连边），把「用户桥梁」压成商品间的边，再跑社区发现</li>
        <li><strong>加相似度边</strong>：SimHash / MinHash 相似评论的用户之间加边，让刷评团伙更容易抱团</li>
        <li><strong>提高分辨率</strong>：Louvain 改多层/调 resolution，或换 Label Propagation 适配稀疏图</li>
        <li><strong>聚焦高风险子图</strong>：只取异常用户 + 其评论商品导出子图，社区数会少而清晰</li>
      </ol>
    </div>
    </div>
  </div>
</template>

<script setup>
import { ref, onMounted, nextTick, computed } from 'vue'
import * as echarts from 'echarts'
import api from '../api.js'

const topComms = ref([])
const mixedComms = ref([])
const nodeUsers = ref('-')
const nodeProducts = ref('-')
const edges = ref('-')
const communities = ref('-')
const userDeg = ref([])
const prodDeg = ref([])
const typeDist = ref([])
const sizeDist = ref([])
const riskByDeg = ref([])
const highRiskDeg = ref([])
const mixedProducts = ref([])
const commRisk = ref([])
const loading = ref(true)
const loadError = ref('')

const userDegRef = ref(null)
const prodDegRef = ref(null)
const typeRef = ref(null)
const sizeRef = ref(null)
const riskDegRef = ref(null)
const highRiskRef = ref(null)

const fmt = (v) => { const n = Number(v); return Number.isFinite(n) ? n.toFixed(3) : v }
const short = (id) => String(id).slice(-6)
const pct = (a, b) => {
  const x = Number(a), y = Number(b)
  return (y > 0 ? ((x * 100) / y).toFixed(1) : '0') + '%'
}

const avgDegree = computed(() => {
  const u = Number(nodeUsers.value), p = Number(nodeProducts.value), e = Number(edges.value)
  if (!u || !p || !e) return '-'
  return (e * 2 / (u + p)).toFixed(2)
})
const mixedPct = computed(() => {
  const total = Number(communities.value)
  const m = mixedComms.value.length
  if (!total) return '-'
  return ((m * 100) / total).toFixed(2) + '%'
})
const deg1UserPct = computed(() => {
  const row = userDeg.value.find(r => String(r.degree) === '1')
  const total = userDeg.value.reduce((s, r) => s + Number(r.cnt), 0)
  if (!row || !total) return '96%'
  return ((Number(row.cnt) * 100) / total).toFixed(1) + '%'
})

function commType(c) {
  const u = Number(c.user_count), p = Number(c.product_count)
  if (u === 0) return '纯商品'
  if (p === 0) return '纯用户'
  return '混合'
}
function commTypeClass(c) {
  const t = commType(c)
  return t === '混合' ? 'low' : t === '纯用户' ? 's-RUNNING' : 'medium'
}
function mixedInterpret(c) {
  const u = Number(c.user_count), p = Number(c.product_count)
  const low = Number(c.low_rating_ratio)
  if (p === 1 && u >= 50) return `${u} 个用户围绕 1 个商品成群，可关注是否为集中刷评`
  if (low >= 0.8) return '低分占绝对多数，疑似差评集中'
  if (u === 1 && p === 1) return '单用户-单商品，噪声'
  return '小规模用户-商品抱团'
}

function barChart(el, xs, ys, color, yName) {
  if (!el) return
  echarts.init(el).setOption({
    backgroundColor: 'transparent',
    grid: { left: 50, right: 16, top: 30, bottom: 40 },
    tooltip: { trigger: 'axis' },
    xAxis: { type: 'category', data: xs, axisLabel: { color: '#5a6785', rotate: xs.length > 6 ? 45 : 0 } },
    yAxis: { type: 'value', name: yName, nameTextStyle: { color: '#8b97ad' }, axisLabel: { color: '#5a6785' }, splitLine: { lineStyle: { color: '#e6eaf2' } } },
    series: [{ type: 'bar', data: ys, itemStyle: { color, borderRadius: [6, 6, 0, 0] }, barWidth: 28 }]
  })
}

async function reload() {
  loading.value = true
  loadError.value = ''
  try {
    const d = await api.graphOverview()
    const nodes = Array.isArray(d.nodes) ? d.nodes : []
    nodes.forEach(n => {
      if (n.node_type === 'user') nodeUsers.value = n.cnt
      if (n.node_type === 'product') nodeProducts.value = n.cnt
    })
    edges.value = d.edges
    communities.value = d.communities
    topComms.value = Array.isArray(d.top_communities) ? d.top_communities : []
    mixedComms.value = Array.isArray(d.mixed_communities) ? d.mixed_communities : []
    typeDist.value = Array.isArray(d.type_dist) ? d.type_dist : []
    sizeDist.value = Array.isArray(d.size_dist) ? d.size_dist : []
    userDeg.value = Array.isArray(d.user_degree_dist) ? d.user_degree_dist : []
    prodDeg.value = Array.isArray(d.product_degree_dist) ? d.product_degree_dist : []
    riskByDeg.value = Array.isArray(d.risk_by_degree) ? d.risk_by_degree : []
    highRiskDeg.value = Array.isArray(d.high_risk_degree) ? d.high_risk_degree : []
    mixedProducts.value = (Array.isArray(d.mixed_detail) ? d.mixed_detail : []).filter(r => r.node_type === 'product')
    commRisk.value = Array.isArray(d.comm_risk) ? d.comm_risk : []

    // 先结束 loading，让图表容器渲染出来，再初始化 ECharts
    loading.value = false
    await nextTick()
    if (userDegRef.value) barChart(userDegRef.value, userDeg.value.map(r => r.degree), userDeg.value.map(r => Number(r.cnt)), '#4f5df0', '用户数')
    if (prodDegRef.value) barChart(prodDegRef.value, prodDeg.value.map(r => r.degree), prodDeg.value.map(r => Number(r.cnt)), '#06b6d4', '商品数')
    if (riskDegRef.value) barChart(riskDegRef.value, riskByDeg.value.map(r => r.deg_bucket), riskByDeg.value.map(r => Number(r.avg_risk)), '#f59e0b', '平均风险分')
    if (highRiskRef.value) barChart(highRiskRef.value, highRiskDeg.value.map(r => r.utype), highRiskDeg.value.map(r => Number(r.avg_degree)), '#8b5cf6', '平均度')

    if (typeRef.value) {
      echarts.init(typeRef.value).setOption({
        backgroundColor: 'transparent',
        legend: { bottom: 0, textStyle: { color: '#5a6785' } },
        series: [{
          type: 'pie', radius: ['45%', '70%'],
          data: typeDist.value.map(r => ({ name: r.typ, value: Number(r.cnt) })),
          label: { color: '#5a6785' },
          itemStyle: { borderRadius: 6, borderColor: '#fff', borderWidth: 2 }
        }]
      })
    }
    if (sizeRef.value) {
      const order = ['A 1000+', 'B 100-999', 'C 10-99', 'D <10']
      const map = Object.fromEntries(sizeDist.value.map(r => [r.sz, Number(r.cnt)]))
      barChart(sizeRef.value, order, order.map(k => map[k] || 0), '#10b981', '社区数')
    }
    return
  } catch (e) {
    loadError.value = e.message || String(e)
  }
  loading.value = false
}

onMounted(reload)
</script>

<style scoped>
.row { display: grid; grid-template-columns: 1.1fr 1fr; gap: 14px; }
.chart { height: 240px; }
.chart-sm { height: 220px; }
.stat-strip {
  display: grid; grid-template-columns: repeat(6, 1fr); gap: 10px; margin-bottom: 12px;
}
.stat {
  background: var(--panel); border: 1px solid var(--border); border-radius: 10px;
  padding: 12px 10px; text-align: center;
}
.stat .v { font-size: 22px; font-weight: 700; color: var(--text); }
.stat .k { font-size: 11.5px; color: var(--text-3); margin-top: 2px; }
.stat.warn .v { color: #d97706; }
.finding {
  border-left: 4px solid var(--brand);
}
.finding ul { margin: 8px 0 8px 18px; }
.finding li { margin: 4px 0; }
.plan { margin: 6px 0 6px 20px; }
.plan li { margin: 5px 0; }
.high-text { color: #b91c1c; font-weight: 650; }
.loading-box { text-align: center; padding: 28px 16px; }
.loading-text { color: var(--text-2); margin-bottom: 12px; }
.loading-bar {
  height: 6px; border-radius: 999px; background: #e6eaf2; overflow: hidden;
  max-width: 360px; margin: 0 auto;
}
.loading-bar span {
  display: block; height: 100%; width: 40%; border-radius: 999px;
  background: var(--grad); animation: slide 1.2s ease-in-out infinite;
}
@keyframes slide {
  0% { transform: translateX(-100%); }
  100% { transform: translateX(320%); }
}
@media (max-width: 1100px) {
  .stat-strip { grid-template-columns: repeat(3, 1fr); }
  .row { grid-template-columns: 1fr; }
}
</style>
