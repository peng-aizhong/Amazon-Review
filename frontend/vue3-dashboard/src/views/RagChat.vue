<template>
  <div>
    <h2>RAG 智能问答</h2>
    <p class="dim">基于混合检索（BM25 + 向量）的商品知识、评论证据与分析结果问答。结论均附证据编号，可回溯原文。</p>

    <div class="panel ask-panel">
      <h3>请输入问题</h3>
      <div class="chips">
        <span v-for="(ex, i) in examples" :key="i" class="chip" @click="question = ex">{{ ex }}</span>
      </div>

      <div v-if="featured.length" class="featured-box">
        <div class="featured-label dim">证据充足商品（点击可快速设为当前商品）</div>
        <div class="featured-list">
          <button v-for="p in featured" :key="p.parent_asin" class="feat-item"
                  :class="{ active: context.asin === p.parent_asin }"
                  :title="p.product_title" @click="selectProduct({ parent_asin: p.parent_asin, product_title: p.product_title })">
            <span class="feat-tag" :class="p.group === '耳机' ? 'low' : 'medium'">{{ p.group }}</span>
            <span class="feat-name">{{ p.product_title }}</span>
            <span class="feat-count">{{ p.review_count }} 条</span>
          </button>
        </div>
      </div>
      <div class="search-row">
        <input v-model="prodQuery" class="ask-input" placeholder="不记得商品编号？输入商品名搜索（如：weather radio / 蓝牙耳机）"
               @input="debouncedSearch" />
        <button class="btn-ghost" :disabled="!prodQuery.trim()" @click="searchProds">搜索商品</button>
      </div>
      <div class="prod-list" v-if="prodResults.length">
        <div v-for="p in prodResults" :key="p.parent_asin" class="prod-item" @click="selectProduct(p)">
          <span class="mono">{{ p.parent_asin }}</span> {{ p.product_title }}
          <span v-if="p.review_count" class="dim small">· {{ p.review_count }} 条评论</span>
        </div>
      </div>
      <div class="ctx-chip" v-if="context.asin">
        <span class="tag low">当前商品</span>
        <span class="mono">{{ context.asin }}</span>
        <span class="dim">{{ (context.title || '').slice(0, 50) }}</span>
        <span class="chip" @click="clearContext">✕ 清除</span>
      </div>

      <div class="ask-row">
        <input v-model="question" class="ask-input q-input" placeholder="例如：这款商品有哪些主要问题？（选定商品后可直接这么问）"
               @keyup.enter="ask" />
        <button class="btn-primary" :disabled="loading" @click="ask">{{ loading ? '检索中…' : '提问' }}</button>
      </div>
      <div class="status-line dim" v-if="status">
        知识库：商品 {{ status.index_counts.products }} · 评论 {{ status.index_counts.reviews }} ·
        分析 {{ status.index_counts.analysis }} ｜ 向量：{{ status.embedding_model }} ｜
        LLM：{{ (status.llm_configured === true || status.llm_configured === 'true') ? '已配置（外部大模型）' : '未配置（抽取式回答）' }}
      </div>
      <p class="err" v-if="error">{{ error }}</p>
    </div>

    <template v-if="result">
      <div class="panel">
        <h3>AI 分析结果
          <span class="tag" :class="result.mode === 'external_llm' ? 'low' : 'medium'">
            {{ result.mode === 'external_llm' ? '外部大模型' : '证据抽取式' }}
          </span>
          <span class="dim small">意图：{{ intentText(result.intent) }} ｜ 检索：{{ result.retrieval }}</span>
          <span class="dim small" v-if="restored">· 已恢复上次结果</span>
        </h3>
        <div class="answer">{{ result.answer }}</div>
        <p class="dim small">{{ result.limitation }}</p>
      </div>

      <div class="panel" v-if="result.products && result.products.length">
        <h3>检索到的商品信息</h3>
        <div class="prod-card" v-for="(p, i) in result.products" :key="i">
          <img v-if="primaryImage(p) && !imgFailed[p.asin]" :src="primaryImage(p)" class="prod-img"
               :alt="p.title" @error="imgFailed[p.asin] = true" />
          <div v-else class="prod-img prod-img-placeholder">暂无图片</div>
          <div class="prod-info">
            <div class="prod-title">{{ p.title || p.asin }}</div>
            <div class="dim mono">ASIN：{{ p.asin }}</div>
            <div>
              <span v-if="p.average_rating" class="tag low">★ {{ fmt(p.average_rating) }}</span>
              <span v-if="p.rating_number" class="dim">商品页 {{ p.rating_number }} 条评论</span>
              <span v-if="p.dataset_review_count" class="dim">数据集收录 {{ p.dataset_review_count }} 条</span>
              <span v-if="p.price" class="dim">价格 {{ p.price }}</span>
              <span v-if="p.main_category" class="dim">{{ p.main_category }}</span>
            </div>
            <div class="dim small" v-if="p.store">品牌：{{ p.store }}</div>
          </div>
        </div>
      </div>

      <div class="panel">
        <h3>评论证据（{{ result.evidence.length }} 条）</h3>
        <table>
          <thead>
            <tr><th>编号</th><th>类型</th><th>星级</th><th>日期</th><th>验证购买</th><th>标题/内容</th></tr>
          </thead>
          <tbody>
            <tr v-for="(e, i) in result.evidence" :key="e.id">
              <td>证据{{ i + 1 }}</td>
              <td><span class="tag" :class="e.doc_type === 'analysis' ? 'medium' : (Number(e.rating) <= 2 ? 'high' : 'low')">{{ e.source }}</span></td>
              <td>{{ e.rating ? e.rating + ' 星' : '—' }}</td>
              <td class="dim">{{ e.review_date || '—' }}</td>
              <td class="dim">{{ e.verified_purchase || '—' }}</td>
              <td class="evidence-text">
                <div v-if="e.title" class="evi-title">{{ e.title }}</div>
                <div>{{ e.body || e.text }}</div>
                <div class="dim small mono">{{ e.id }}</div>
              </td>
            </tr>
          </tbody>
        </table>
      </div>
    </template>
  </div>
</template>

<script setup>
import { ref, onMounted } from 'vue'
import api from '../api.js'

const question = ref('')
const loading = ref(false)
const error = ref('')
const result = ref(null)
const status = ref(null)
const imgFailed = ref({})
const restored = ref(false)

// 多轮会话：记住上文商品，"这款商品"自动指代
const sessionId = 's-' + Math.random().toString(36).slice(2, 10)
const context = ref({ asin: '', title: '' })

// 商品搜索点选（用户记不住 ASIN）
const prodQuery = ref('')
const prodResults = ref([])
const featured = ref([])
let searchTimer = null

const examples = [
  '这款商品有哪些主要问题？',
  '用户对续航的评价怎么样？',
  '它的音质好不好',
  '这款商品存在质量风险吗？'
]

const intentMap = {
  product_qa: '商品知识问答', review_evidence: '评论证据问答',
  compare: '商品对比分析', risk: '商品质量风险分析', recommend: '推荐解释'
}
const intentText = (k) => intentMap[k] || k
const fmt = (v) => { const n = Number(v); return Number.isFinite(n) ? n.toFixed(1) : v }

function primaryImage(p) {
  const imgs = p.images || []
  const hit = imgs.find(i => i.image_url) || imgs[0]
  return hit ? (hit.image_url || hit.hi_res || hit.thumb) : ''
}

function debouncedSearch() {
  clearTimeout(searchTimer)
  searchTimer = setTimeout(searchProds, 400)
}
async function searchProds() {
  const q = prodQuery.value.trim()
  if (!q) { prodResults.value = []; return }
  try { prodResults.value = await api.ragSearchProducts(q, 8) } catch (e) { prodResults.value = [] }
}
function selectProduct(p) {
  context.value = { asin: p.parent_asin, title: p.product_title }
  prodResults.value = []
  prodQuery.value = ''
}
function clearContext() { context.value = { asin: '', title: '' } }

async function ask() {
  const q = question.value.trim()
  if (!q) return
  loading.value = true
  error.value = ''
  try {
    result.value = await api.ragAsk({
      question: q, topK: 8,
      session_id: sessionId,
      context_asin: context.value.asin
    })
    restored.value = false
    // 回答后自动记住商品，下一轮"这款/它"直接沿用
    if (result.value.context_asin) {
      context.value = {
        asin: result.value.context_asin,
        title: result.value.context_title || context.value.title
      }
    }
  } catch (e) {
    error.value = e.message || String(e)
  } finally {
    loading.value = false
  }
}

onMounted(async () => {
  try { status.value = await api.ragStatus() } catch (e) { /* 状态非关键 */ }
  try { featured.value = await api.ragFeatured(8) } catch (e) { featured.value = [] }
  // 恢复上次问答结果，下次打开页面无需重新提问即可看到
  try {
    const last = await api.ragLast()
    if (last && last.answer) {
      result.value = last
      restored.value = true
      question.value = last.question || ''
      if (last.context_asin) {
        context.value = {
          asin: last.context_asin,
          title: last.context_title || last.located_by || ''
        }
      }
    }
  } catch (e) { /* 首次使用没有历史记录 */ }
})
</script>

<style scoped>
.ask-panel .ask-row { display: flex; gap: 10px; margin-top: 10px; }
.search-row { display: flex; gap: 10px; margin: 10px 0 6px; }
.btn-ghost { padding: 8px 14px; border: 1px solid var(--border, #d0d7de); border-radius: 8px; background: #fff; cursor: pointer; }
.btn-ghost:disabled { opacity: .5; cursor: default; }
.prod-list { border: 1px solid var(--border, #d0d7de); border-radius: 8px; max-height: 220px; overflow: auto; }
.prod-item { padding: 8px 12px; cursor: pointer; font-size: 13px; border-bottom: 1px solid var(--border, #eef1f4); }
.prod-item:hover { background: #f6f8fa; }
.ctx-chip { display: flex; align-items: center; gap: 8px; margin: 8px 0; padding: 6px 10px; background: #f0f6ff; border-radius: 8px; font-size: 12px; }
.ask-input { flex: 1; padding: 10px 12px; border: 1px solid var(--border, #d0d7de); border-radius: 8px; font-size: 14px; }
.chips { display: flex; flex-wrap: wrap; gap: 8px; margin-bottom: 8px; }
.chip { padding: 4px 10px; border: 1px solid var(--border, #d0d7de); border-radius: 999px; font-size: 12px; cursor: pointer; color: #57606a; }
.chip:hover { background: #f6f8fa; }
.featured-box { margin: 8px 0 10px; padding: 10px 12px; background: #f8fafc; border: 1px solid var(--border, #e2e8f0); border-radius: 10px; }
.featured-label { font-size: 12px; margin-bottom: 7px; }
.featured-list { display: grid; grid-template-columns: repeat(2, minmax(0, 1fr)); gap: 7px; }
.feat-item { display: flex; align-items: center; gap: 7px; padding: 6px 9px; border: 1px solid var(--border, #d0d7de); border-radius: 8px; background: #fff; cursor: pointer; text-align: left; font-size: 12px; color: var(--text, #1f2937); min-width: 0; }
.feat-item:hover { border-color: #93c5fd; background: #f0f7ff; }
.feat-item.active { border-color: #3b82f6; box-shadow: 0 0 0 2px rgba(59,130,246,.12); }
.feat-tag { flex: none; font-size: 11px; padding: 1px 6px; border-radius: 999px; background: #e0f2fe; color: #0369a1; }
.feat-tag.low { background: #dcfce7; color: #166534; }
.feat-name { flex: 1; min-width: 0; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
.feat-count { flex: none; color: #64748b; font-size: 11px; }
@media (max-width: 900px) { .featured-list { grid-template-columns: 1fr; } }
.status-line { margin-top: 8px; font-size: 12px; }
.answer { white-space: pre-wrap; line-height: 1.8; font-size: 14px; background: #f6f8fa; border-radius: 8px; padding: 14px 16px; margin: 8px 0; }
.prod-card { display: flex; gap: 14px; padding: 12px 0; border-bottom: 1px solid var(--border, #d0d7de); }
.prod-img { width: 96px; height: 96px; object-fit: contain; border: 1px solid var(--border, #d0d7de); border-radius: 8px; background: #fff; }
.prod-img-placeholder { display: flex; align-items: center; justify-content: center; color: #94a3b8; font-size: 12px; background: #f1f5f9; }
.prod-info { display: flex; flex-direction: column; gap: 6px; }
.prod-title { font-weight: 600; }
.evidence-text { white-space: pre-wrap; line-height: 1.6; }
.evi-title { font-weight: 600; }
.small { font-size: 12px; }
.err { color: #d1242f; }
</style>
