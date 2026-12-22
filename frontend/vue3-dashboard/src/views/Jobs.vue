<template>
  <div>
    <h2>实验任务</h2>
    <div class="panel">
      <table>
        <thead><tr><th>任务</th><th>说明</th><th>状态</th><th>操作</th></tr></thead>
        <tbody>
          <tr v-for="j in jobs" :key="j.id">
            <td><strong>{{ j.name }}</strong><div class="dim mono">{{ j.id }}</div></td>
            <td class="dim">{{ j.desc }}</td>
            <td>
              <span class="tag" :class="tagClass(j.id)">{{ statusOf(j.id) }}</span>
              <div class="dim result" v-if="resultOf(j.id)">{{ resultOf(j.id) }}</div>
            </td>
            <td><button class="btn-primary" :disabled="running === j.id" @click="run(j.id)">
              {{ running === j.id ? '运行中…' : '运行' }}</button></td>
          </tr>
        </tbody>
      </table>
    </div>
  </div>
</template>

<script setup>
import { ref, onMounted, onUnmounted } from 'vue'
import api from '../api.js'

const jobs = [
  { id: 'review_stats', name: '实验一 评论统计', desc: '评分/文本/用户/商品/时间统计 → 5 张 Hive 表' },
  { id: 'anomaly', name: '实验二 异常检测', desc: 'Z-Score + Isolation Forest → review_anomaly_results' },
  { id: 'sentiment', name: 'Spark MLlib 情感分类', desc: 'TF-IDF + 逻辑回归/朴素贝叶斯 → sentiment_*' },
  { id: 'duplicate', name: '实验三 近重复评论', desc: 'SHA1 + SimHash + MinHashLSH → duplicate_*' },
  { id: 'user_anomaly', name: '实验四 用户异常', desc: '四维用户风险分 → user_anomaly_results' },
  { id: 'louvain', name: '实验五 Louvain 社区', desc: 'GraphX 二部图 + Louvain → graph_*' },
  { id: 'graph_risk', name: '图拓扑 × 用户风险', desc: '离线预聚合度数、风险等级与社区风险 → graph_risk_*' },
  { id: 'risk', name: '实验六 商品风险', desc: '六维加权 → product_risk_results' },
  { id: 'trend', name: '实验七 趋势预测', desc: 'LR + RF 月度评论量预测 → product_trend_predictions' },
  { id: 'kmeans', name: '商品 KMeans 分群', desc: 'Spark MLlib 标准化 + K=3—7 轮廓系数选择 → product_clusters' },
  { id: 'explainability', name: '模型解释预聚合', desc: '生成 KMeans 标准化簇中心解释 → kmeans_cluster_centers' },
  { id: 'replay', name: '实验八 Kafka 回放', desc: '历史评论写入 Kafka，供 Flink 消费' }
]
const st = ref({})
const running = ref('')

function statusOf(id) { return (st.value[id] && st.value[id].status) || 'IDLE' }
function resultOf(id) { return (st.value[id] && st.value[id].result) || '' }
function tagClass(id) {
  const s = statusOf(id)
  return s === 'SUCCESS' ? 'low' : s === 'FAILED' ? 'high' : s === 'RUNNING' ? 's-RUNNING' : 'medium'
}

async function refresh() {
  try {
    const d = await api.jobStatus()
    const items = Array.isArray(d) ? d : (d.data || [])
    const m = {}
    items.forEach(i => { m[i.job] = i })
    st.value = m
  } catch (e) { /* 忽略 */ }
}

async function run(id) {
  running.value = id
  try { await api.runJob(id) } catch (e) { alert(e.message) }
  running.value = ''
  refresh()
}

let timer
onMounted(() => { refresh(); timer = setInterval(refresh, 3000) })
onUnmounted(() => clearInterval(timer))
</script>

<style scoped>
.result { max-width: 420px; margin-top: 6px; word-break: break-all; }
.btn-primary {
  background: var(--grad); border: none; color: #fff; font-weight: 650;
}
.btn-primary:hover { filter: brightness(1.08); color: #fff; border: none; }
</style>
