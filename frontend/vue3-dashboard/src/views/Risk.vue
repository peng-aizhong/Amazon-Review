<template>
  <div>
    <div style="display:flex;align-items:center;justify-content:space-between">
      <h2>商品风险评估</h2>
      <a class="btn-primary" style="text-decoration:none;display:inline-block;padding:8px 14px;font-size:13px"
         :href="'/api/report/risk.csv' + (level ? '?level=' + level : '')">导出筛选 CSV</a>
    </div>
    <div class="row">
      <div class="panel"><h3>风险等级分布</h3><div ref="pieRef" class="chart"></div></div>
      <div class="panel"><h3>风险 Top10 商品</h3><div ref="barRef" class="chart2"></div></div>
    </div>
    <div class="panel">
      <h3 class="list-head">高/中风险商品列表
        <span class="filters">
          <input v-model="keyword" class="search-input" placeholder="搜索商品名称或 ASIN" @keyup.enter="load" />
          <select v-model="level" @change="load">
            <option value="">全部</option>
            <option value="high">高风险</option><option value="medium">中风险</option><option value="low">低风险</option>
          </select>
          <select v-model="sort" @change="load">
            <option value="score">按风险分排序</option>
            <option value="reviews">按评论数排序</option>
            <option value="low_rating">按低评分率排序</option>
            <option value="anomaly">按异常比例排序</option>
          </select>
          <button class="btn-primary" style="padding:6px 12px;font-size:12.5px" @click="load">搜索</button>
        </span>
      </h3>
      <table>
        <thead><tr>
          <th>商品名称</th><th>风险分</th><th>等级</th><th>评论数</th><th>均分</th><th>异常比例</th><th>重复比例</th><th>原因</th>
          <th>解释</th>
        </tr></thead>
        <tbody>
          <tr v-for="(r, i) in items" :key="i">
            <td><router-link class="pname" style="color:inherit;text-decoration:none" :title="r.product_title" :to="{ path: '/product', query: { asin: r.parent_asin } }">{{ r.product_title || r.parent_asin }}</router-link></td>
            <td>{{ fmt(r.product_risk_score) }}</td>
            <td><span class="tag" :class="r.risk_level">{{ riskText(r.risk_level) }}</span></td>
            <td>{{ r.review_count }}</td>
            <td>{{ fmt(r.avg_rating) }}</td>
            <td>{{ fmt(r.anomaly_ratio) }}</td>
            <td>{{ fmt(r.duplicate_ratio) }}</td>
            <td class="dim">{{ reasonText(r.risk_reason) }}</td>
            <td><button class="btn-primary" :disabled="explaining" @click="startExplain(r)">AI 解释</button></td>
          </tr>
        </tbody>
      </table>
    </div>

    <div class="panel" ref="aiPanelRef" v-if="selectedProduct">
      <h3>
        RAG 风险解释 · {{ selectedProduct.product_title || selectedProduct.parent_asin }}
        <span class="tag" :class="aiResult?.mode === 'external_llm' ? 'low' : 'medium'">
          {{ aiResult ? (aiResult.mode === 'external_llm' ? '外部大模型' : '证据摘要降级') : '等待生成' }}
        </span>
        <span class="tag medium" v-if="restoredAi">已恢复上次结果</span>
      </h3>
      <div class="loading-line" v-if="explaining">正在结合风险指标和原始评论生成解释，请稍候…</div>
      <p class="err" v-if="explainError">{{ explainError }}</p>

      <template v-if="aiResult">
        <h4>模型回答</h4>
        <div class="answer">{{ aiResult.answer }}</div>
        <h4>目标字段来源</h4>
        <table>
          <thead><tr><th>指标</th><th>当前值</th><th>目标字段</th></tr></thead>
          <tbody>
            <tr v-for="f in aiResult.field_sources" :key="f.id">
              <td>{{ f.label }}</td>
              <td>{{ f.value }}</td>
              <td class="mono dim">{{ f.source }}</td>
            </tr>
          </tbody>
        </table>

        <h4>原始评论证据</h4>
        <table>
          <thead><tr><th>星级</th><th>日期</th><th>helpful</th><th>验证购买</th><th>标题</th><th>评论正文</th></tr></thead>
          <tbody>
            <tr v-for="r in aiResult.review_sources" :key="r.id">
              <td>{{ r.rating }}</td>
              <td>{{ r.review_date }}</td>
              <td>{{ r.helpful_vote }}</td>
              <td>{{ r.verified_purchase }}</td>
              <td>{{ r.title }}</td>
              <td class="evidence-text">{{ r.value }}</td>
            </tr>
          </tbody>
        </table>
      </template>
    </div>
  </div>
</template>

<script setup>
import { ref, onMounted, nextTick } from 'vue'
import * as echarts from 'echarts'
import api from '../api.js'
import { riskText, reasonText } from '../labels.js'

const items = ref([]); const level = ref(''); const keyword = ref(''); const sort = ref('score')
const pieRef = ref(null); const barRef = ref(null)
const aiPanelRef = ref(null)
const selectedProduct = ref(null)
const aiResult = ref(null)
const explaining = ref(false)
const restoredAi = ref(false)
const explainError = ref('')
const fmt = (v) => { const n = Number(v); return Number.isFinite(n) ? n.toFixed(3) : v }
const arr = (d) => Array.isArray(d) ? d : []

async function load() { items.value = arr(await api.riskList(level.value, keyword.value.trim(), sort.value)) }

async function startExplain(row) {
  selectedProduct.value = row
  aiResult.value = null
  restoredAi.value = false
  explainError.value = ''
  explaining.value = true
  await nextTick()
  if (aiPanelRef.value) aiPanelRef.value.scrollIntoView({ behavior: 'smooth', block: 'start' })
  try {
    aiResult.value = await api.explainProductRisk({
      asin: row.parent_asin
    })
  } catch (e) {
    explainError.value = e.message || String(e)
  } finally {
    explaining.value = false
  }
}

function short(t) { return t && t.length > 22 ? t.slice(0, 22) + '…' : (t || '') }

onMounted(async () => {
  await load()
  const [dist, top] = await Promise.all([api.riskDist(), api.riskTop()])
  await nextTick()
  const distArr = arr(dist); const topArr = arr(top)
  if (pieRef.value) {
    echarts.init(pieRef.value).setOption({
      backgroundColor: 'transparent',
      legend: { bottom: 0, textStyle: { color: '#5a6785' } },
      series: [{
        type: 'pie', radius: ['45%', '70%'],
        data: distArr.map(r => ({ name: riskText(r.risk_level), value: Number(r.cnt) })),
        label: { color: '#5a6785' },
        itemStyle: { borderRadius: 6, borderColor: '#fff', borderWidth: 2 }
      }]
    })
  }
  if (barRef.value) {
    echarts.init(barRef.value).setOption({
      backgroundColor: 'transparent',
      grid: { left: 10, right: 30, top: 10, bottom: 10, containLabel: true },
      xAxis: { type: 'value', axisLabel: { color: '#5a6785' }, splitLine: { lineStyle: { color: '#e6eaf2' } } },
      yAxis: {
        type: 'category',
        data: topArr.map(r => short(r.product_title || r.parent_asin)).reverse(),
        axisLabel: { color: '#5a6785', width: 150, overflow: 'truncate' }
      },
      series: [{
        type: 'bar',
        data: topArr.map(r => Number(r.product_risk_score)).reverse(),
        itemStyle: { color: '#ef4444', borderRadius: [0, 6, 6, 0] }, barWidth: 14
      }],
      tooltip: {
        trigger: 'axis',
        formatter: (ps) => {
          const i = topArr.length - 1 - ps[0].dataIndex
          const r = topArr[i]
          return `${r.product_title || r.parent_asin}<br/>风险分：${r.product_risk_score}`
        }
      }
    })
  }

  // 恢复上次商品风险 AI 解释
  try {
    const last = await api.explainProductRiskLast()
    if (last && last.result) {
      const row = items.value.find(r => r.parent_asin === last.asin)
      selectedProduct.value = row || { parent_asin: last.asin, product_title: '商品 ' + last.asin }
      aiResult.value = last.result
      restoredAi.value = true
    }
  } catch (e) { /* 首次使用没有历史记录 */ }
})
</script>

<style scoped>
.row { display: grid; grid-template-columns: 1fr 1.2fr; gap: 14px; }
.chart { height: 280px; }
.chart2 { height: 300px; }
.pname { max-width: 280px; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; display: inline-block; vertical-align: bottom; font-weight: 550; }
.loading-line { margin: 12px 0; padding: 10px 12px; border-radius: 9px; background: rgba(79,93,240,.08); color: var(--brand); }
.answer { white-space: pre-wrap; line-height: 1.75; background: var(--panel-2); border: 1px solid var(--border); border-radius: 10px; padding: 14px; }
.cite { color: var(--brand); font-weight: 700; font-family: var(--mono); }
.evidence-text { max-width: 620px; white-space: normal; line-height: 1.5; }
h4 { margin: 18px 0 8px; color: var(--text-2); }
.err { color: #b91c1c; }
.list-head { display: flex; align-items: center; justify-content: space-between; gap: 10px; flex-wrap: wrap; }
.filters { display: flex; align-items: center; gap: 8px; flex-wrap: wrap; font-weight: 400; }
.search-input { padding: 6px 10px; border: 1px solid var(--border, #d0d7de); border-radius: 6px; font-size: 12.5px; min-width: 200px; }
</style>
