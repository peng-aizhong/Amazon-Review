<template>
  <div>
    <h2>智能体 Agent</h2>
    <p class="dim">把总览统计、只读 SQL、商品风险、趋势预测和 RAG 知识库封装成工具，由大模型自动规划调用；未配置 LLM 密钥时使用本地规则路由，同样真实执行工具、不编造数据。</p>

    <div class="panel">
      <div class="status-line dim" v-if="status">
        模式：{{ status.llm_configured ? '外部大模型（' + status.model + '）' : '本地规则路由（未配置 LLM_API_KEY）' }}
        ｜ 可用工具：{{ status.tool_count }} 个
      </div>
      <div class="chips">
        <span v-for="(ex, i) in examples" :key="i" class="chip" @click="ask(ex)">{{ ex }}</span>
      </div>
      <div class="ask-row">
        <input v-model="input" class="ask-input" placeholder="例如：帮我看看哪些商品风险最高 / 商品 B09XXJ5XNG 有什么问题 / 直接输入 SELECT 查询"
               @keyup.enter="ask()" />
        <button class="btn-primary" :disabled="loading" @click="ask()">{{ loading ? '思考中…' : '发送' }}</button>
        <button class="btn-ghost" :disabled="loading" @click="clear">清空</button>
      </div>
      <p class="err" v-if="error">{{ error }}</p>
    </div>

    <div class="panel" v-if="messages.length">
      <div class="dim small" v-if="restored" style="margin-bottom: 6px">已恢复上次对话</div>
      <div v-for="(m, i) in messages" :key="i" class="turn">
        <div class="user-line"><span class="tag low">你</span><span class="user-text">{{ m.question }}</span></div>
        <div class="assistant-card">
          <div class="assistant-head">
            <span class="tag" :class="m.mode && m.mode.startsWith('llm') && m.mode === 'llm_function_calling' ? 'low' : 'medium'">
              {{ modeText(m.mode) }}
            </span>
            <span class="dim small">{{ m.elapsed_ms }} ms ｜ 调用工具 {{ (m.steps || []).length }} 次</span>
          </div>
          <div class="answer">{{ m.answer }}</div>
          <details v-if="m.steps && m.steps.length" class="steps">
            <summary>查看工具调用过程</summary>
            <div v-for="(s, si) in m.steps" :key="si" class="step">
              <div class="step-title"><span class="mono">{{ si + 1 }}. {{ s.tool }}</span></div>
              <div class="dim small mono">参数：{{ JSON.stringify(s.args) }}</div>
              <div class="dim small step-preview">结果：{{ s.result_preview }}</div>
            </div>
          </details>
        </div>
      </div>
    </div>
  </div>
</template>

<script setup>
import { ref, onMounted } from 'vue'
import api from '../api.js'

const input = ref('')
const loading = ref(false)
const error = ref('')
const status = ref(null)
const messages = ref([])
const restored = ref(false)
let sessionId = 'agent-' + Math.random().toString(36).slice(2, 10)

const examples = [
  '数据总览',
  '有哪些商品分类？各有多少商品？',
  '列出高风险最高的10个商品',
  '评论最多的10个商品是哪些？',
  '情感分类模型的准确率怎么样？',
  '近重复评论有多少？主要用什么方法检测？',
  '异常用户有多少？风险最高的用户是谁？',
  '商品聚类分群的结果是什么？',
  '社区发现的大致情况怎么样？',
  '最近的实时预警有哪些？',
  '搜索 weather radio 相关的商品',
  '商品 B09XXJ5XNG 的风险如何？',
  '对比 B09XXJ5XNG 和 B000P708NM 两个商品',
  'SELECT anomaly_level, COUNT(*) cnt FROM review_anomaly_results GROUP BY anomaly_level'
]

const modeMap = {
  llm_function_calling: '大模型工具调用',
  llm_fallback_after_tools: '大模型 + 本地汇总',
  local_router: '本地规则路由',
  local_router_fallback: '本地规则路由（模型调用失败降级）'
}
const modeText = (m) => modeMap[m] || m || ''

async function ask(preset) {
  const q = (typeof preset === 'string' ? preset : input.value).trim()
  if (!q || loading.value) return
  loading.value = true
  error.value = ''
  try {
    let r
    try {
      r = await api.agentChat({ message: q, session_id: sessionId })
    } catch (e) {
      // 后端重启/短暂断连时自动重试一次，避免直接显示英文 Network Error
      if (!e.response && /network error/i.test(e.message || '')) {
        await new Promise(resolve => setTimeout(resolve, 1500))
        r = await api.agentChat({ message: q, session_id: sessionId })
      } else {
        throw e
      }
    }
    messages.value.push({
      question: q,
      answer: r.answer,
      mode: r.mode,
      elapsed_ms: r.elapsed_ms,
      steps: r.steps || []
    })
    restored.value = false
    input.value = ''
  } catch (e) {
    const msg = e.message || String(e)
    error.value = /network error/i.test(msg) ? '连接后端失败，请确认后端服务正在运行后重试' : msg
  } finally {
    loading.value = false
  }
}

async function clear() {
  try { await api.agentClear({ session_id: sessionId }) } catch (e) { /* 忽略 */ }
  messages.value = []
  error.value = ''
  restored.value = false
}

onMounted(async () => {
  try { status.value = await api.agentStatus() } catch (e) { /* 状态非关键 */ }
  // 恢复上次对话记录；同一会话 id 继续有效，后端也会恢复上下文
  try {
    const h = await api.agentHistory()
    if (h && Array.isArray(h.messages) && h.messages.length) {
      messages.value = h.messages
      if (h.session_id) sessionId = h.session_id
      restored.value = true
    }
  } catch (e) { /* 首次使用没有历史记录 */ }
})
</script>

<style scoped>
.status-line { margin-bottom: 10px; font-size: 12px; }
.chips { display: flex; flex-wrap: wrap; gap: 8px; margin-bottom: 10px; }
.chip { padding: 4px 10px; border: 1px solid var(--border, #d0d7de); border-radius: 999px; font-size: 12px; cursor: pointer; color: #57606a; }
.chip:hover { background: #f6f8fa; }
.ask-row { display: flex; gap: 10px; }
.ask-input { flex: 1; padding: 10px 12px; border: 1px solid var(--border, #d0d7de); border-radius: 8px; font-size: 14px; }
.btn-ghost { padding: 8px 14px; border: 1px solid var(--border, #d0d7de); border-radius: 8px; background: #fff; cursor: pointer; }
.btn-ghost:disabled { opacity: .5; cursor: default; }
.turn { padding: 14px 0; border-bottom: 1px solid var(--border, #e5e9ef); }
.turn:last-child { border-bottom: none; }
.user-line { display: flex; align-items: flex-start; gap: 8px; margin-bottom: 10px; }
.user-text { font-size: 14px; font-weight: 600; line-height: 1.6; word-break: break-word; }
.assistant-head { display: flex; align-items: center; gap: 10px; margin-bottom: 8px; }
.answer { white-space: pre-wrap; line-height: 1.8; font-size: 14px; background: #f6f8fa; border-radius: 8px; padding: 12px 14px; }
.steps { margin-top: 10px; font-size: 12px; }
.steps summary { cursor: pointer; color: var(--brand, #4f5df0); }
.step { margin-top: 8px; padding: 8px 10px; background: #fff; border: 1px solid var(--border, #e5e9ef); border-radius: 8px; }
.step-title { font-weight: 650; margin-bottom: 4px; }
.step-preview { margin-top: 4px; word-break: break-all; line-height: 1.6; }
.small { font-size: 12px; }
</style>
