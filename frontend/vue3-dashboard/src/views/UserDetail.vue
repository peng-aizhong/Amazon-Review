<template>
  <div>
    <div class="page-head">
      <h2>用户画像详情</h2>
      <div class="search-box">
        <input v-model="userId" class="ask-input" placeholder="输入用户 ID（可从用户异常行为页点击进入）"
               @keyup.enter="load" />
        <button class="btn-primary" @click="load">查询</button>
      </div>
    </div>
    <div class="quick-row" v-if="quickUsers.length">
      <span class="dim">高风险用户示例：</span>
      <span v-for="u in quickUsers" :key="u.user_id" class="chip" @click="pickUser(u.user_id)">
        {{ u.user_id.slice(0, 12) }}…（风险分 {{ fmt(u.user_risk_score) }}）
      </span>
    </div>
    <p class="dim" v-if="!data && !error">输入用户 ID 可查看该用户的基础特征、异常行为评估、图节点度数、评分分布和最近评论。也可以从左侧“用户异常行为”页的高风险用户列表直接点击用户进入。</p>
    <p class="err" v-if="error">{{ error }}</p>

    <template v-if="data">
      <div class="row2">
        <div class="panel">
          <h3>基础特征 <span class="mono dim small">{{ data.user_id }}</span></h3>
          <div class="meta-grid" v-if="hasProfile">
            <div><span class="dim">评论数</span><span>{{ profile.review_count }}</span></div>
            <div><span class="dim">平均评分</span><span>{{ fmt(profile.avg_rating) }}</span></div>
            <div><span class="dim">评分方差</span><span>{{ fmt(profile.rating_variance) }}</span></div>
            <div><span class="dim">低分评论数</span><span>{{ profile.low_rating_count }}</span></div>
            <div><span class="dim">高分评论数</span><span>{{ profile.high_rating_count }}</span></div>
            <div><span class="dim">图节点度数</span><span>{{ data.degree || '0' }}</span></div>
          </div>
          <div class="dim" v-else>用户特征表中没有找到该用户。</div>
        </div>
        <div class="panel">
          <h3>异常行为评估</h3>
          <template v-if="hasAnomaly">
            <div class="risk-line">
              <span class="tag" :class="anomaly.anomaly_level">{{ lvText(anomaly.anomaly_level) }}</span>
              <span>UserRisk 分值 <strong>{{ fmt(anomaly.user_risk_score) }}</strong></span>
            </div>
            <div class="meta-grid">
              <div><span class="dim">评论数</span><span>{{ anomaly.review_count }}</span></div>
              <div><span class="dim">涉及商品数</span><span>{{ anomaly.product_count }}</span></div>
              <div><span class="dim">评论频率</span><span>{{ fmt(anomaly.review_frequency) }}</span></div>
              <div><span class="dim">短间隔评论数</span><span>{{ anomaly.short_interval_count }}</span></div>
            </div>
            <div class="dim small risk-reason">异常原因：{{ reasonText(anomaly.anomaly_reason) }}</div>
          </template>
          <div class="dim" v-else>该用户暂无异常行为评估记录。</div>
        </div>
      </div>

      <div class="panel"><h3>评分分布</h3><div ref="ratingRef" class="chart"></div></div>

      <div class="panel">
        <h3>最近评论（最多 20 条）</h3>
        <table v-if="(data.reviews || []).length">
          <thead><tr><th>商品</th><th>评分</th><th>日期</th><th>有用票</th><th>验证购买</th><th>标题</th><th>内容摘要</th></tr></thead>
          <tbody>
            <tr v-for="(r, i) in data.reviews" :key="i">
              <td>
                <router-link style="color:inherit" :to="{ path: '/product', query: { asin: r.parent_asin } }">
                  {{ r.product_title || r.parent_asin }}
                </router-link>
              </td>
              <td>{{ r.rating }}</td>
              <td>{{ r.review_date }}</td>
              <td>{{ r.helpful_vote }}</td>
              <td>{{ r.verified_purchase }}</td>
              <td>{{ r.review_title }}</td>
              <td class="dim">{{ r.text_preview }}</td>
            </tr>
          </tbody>
        </table>
        <div class="dim" v-else>暂无该用户的评论记录。</div>
      </div>
    </template>
  </div>
</template>

<script setup>
import { ref, computed, onMounted, nextTick, watch } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import * as echarts from 'echarts'
import api from '../api.js'
import { lvText, reasonText } from '../labels.js'

const route = useRoute(); const router = useRouter()
const userId = ref('')
const quickUsers = ref([])
const data = ref(null); const error = ref('')
const ratingRef = ref(null)
let chart = null

const profile = computed(() => (data.value && data.value.profile) || {})
const anomaly = computed(() => (data.value && data.value.anomaly) || {})
const hasProfile = computed(() => Object.keys(profile.value).some(k => profile.value[k] !== null && profile.value[k] !== ''))
const hasAnomaly = computed(() => Object.keys(anomaly.value).some(k => anomaly.value[k] !== null && anomaly.value[k] !== ''))
const arr = (d) => Array.isArray(d) ? d : []
const fmt = (v) => { const n = Number(v); return Number.isFinite(n) ? n.toFixed(4) : '-' }
const num = (v) => { const n = Number(v); return Number.isFinite(n) ? n : 0 }
function pickUser(uid) { userId.value = uid; load() }

async function load() {
  const uid = userId.value.trim()
  if (!uid) return
  error.value = ''
  try {
    data.value = await api.userDetail(uid)
    if (route.query.user_id !== uid) router.replace({ path: '/user', query: { user_id: uid } })
    await nextTick()
    render()
  } catch (e) {
    error.value = e.message || String(e)
    data.value = null
  }
}

function render() {
  if (chart) { try { chart.dispose() } catch (e) { /* ignore */ } chart = null }
  if (!ratingRef.value || !data.value) return
  const rows = data.value.rating_dist || []
  const ratings = ['1', '2', '3', '4', '5']
  chart = echarts.init(ratingRef.value)
  chart.setOption({
    backgroundColor: 'transparent',
    tooltip: { trigger: 'axis' },
    grid: { left: 50, right: 20, top: 25, bottom: 30 },
    xAxis: { type: 'category', data: ratings.map(r => r + ' 星'), axisLabel: { color: '#5a6785' } },
    yAxis: { type: 'value', axisLabel: { color: '#5a6785' }, splitLine: { lineStyle: { color: '#e6eaf2' } } },
    series: [{
      type: 'bar',
      data: ratings.map(r => num((rows.find(x => String(x.rating) === r) || {}).cnt)),
      itemStyle: { color: '#4f5df0', borderRadius: [4, 4, 0, 0] }
    }]
  })
}

watch(() => route.query.user_id, (v) => {
  if (v && String(v) !== userId.value) { userId.value = String(v); load() }
})

onMounted(async () => {
  const uid = route.query.user_id
  if (uid) { userId.value = String(uid); load(); return }
  try {
    const list = arr(await api.usersAnomaly())
    quickUsers.value = list.slice(0, 5)
    if (list.length) { userId.value = list[0].user_id; load() }
  } catch (e) { error.value = e.message || String(e) }
})
</script>

<style scoped>
.page-head { display: flex; align-items: center; justify-content: space-between; gap: 20px; flex-wrap: wrap; }
.search-box { display: flex; gap: 10px; min-width: 360px; flex: 1; max-width: 520px; }
.ask-input { flex: 1; padding: 10px 12px; border: 1px solid var(--border, #d0d7de); border-radius: 8px; font-size: 14px; }
.row2 { display: grid; grid-template-columns: 1fr 1fr; gap: 14px; }
.meta-grid { display: grid; grid-template-columns: 1fr 1fr; gap: 8px 16px; font-size: 13px; }
.meta-grid > div { display: flex; gap: 8px; align-items: baseline; }
.risk-line { display: flex; gap: 12px; align-items: center; margin-bottom: 10px; font-size: 13px; flex-wrap: wrap; }
.risk-reason { margin-top: 10px; line-height: 1.7; word-break: break-all; }
.chart { height: 260px; }
.small { font-size: 12px; }
.err { color: #b91c1c; }
@media (max-width: 900px) { .row2 { grid-template-columns: 1fr; } }
.quick-row { display: flex; align-items: center; gap: 8px; flex-wrap: wrap; margin: 8px 0 4px; }
.chip { padding: 4px 10px; border: 1px solid var(--border, #d0d7de); border-radius: 999px; font-size: 12px; cursor: pointer; color: #57606a; background: #fff; }
.chip:hover { background: #f6f8fa; }
</style>
