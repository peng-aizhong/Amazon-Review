<template>
  <div>
    <h2>评论情感分类</h2>
    <div class="cards" v-if="summary.length">
      <div class="card">
        <div class="num">{{ summary[0].evaluated_rows }}</div>
        <div class="lbl">测试集评论</div>
      </div>
      <div class="card warn">
        <div class="num">{{ summary[0].mismatch_rows }}</div>
        <div class="lbl">情感与星级不一致</div>
      </div>
      <div class="card">
        <div class="num">{{ fmt(summary[0].average_confidence) }}</div>
        <div class="lbl">平均置信度</div>
      </div>
      <div class="card">
        <div class="num mono">{{ bestModel }}</div>
        <div class="lbl">验证集选定模型</div>
      </div>
    </div>

    <div class="panel" v-if="bertTest">
      <h3>预训练语言模型微调 · DistilBERT</h3>
      <p class="dim" style="margin:6px 0 12px">
        基座 distilbert-base-uncased（WordPiece 分词 + 二分类头），AdamW(lr=2e-5) 与类别权重平衡、fp16 混合精度训练；
        与上方 Spark 基线共用商品级 70/15/15 哈希划分。本实验采用子集训练
        （{{ fmtInt(bertArgs.max_train) }} 条训练 / {{ fmtInt(bertArgs.max_eval) }} 条验证与测试），
        与上方 67,420 条测试集的全量 TF-IDF 基线样本规模不同，结果用于方法验证与趋势对照。
      </p>
      <div class="cards" style="margin-top:0">
        <div class="card"><div class="num">{{ pct(bertTest.accuracy) }}</div><div class="lbl">Accuracy</div></div>
        <div class="card"><div class="num">{{ pct(bertTest.macro_f1) }}</div><div class="lbl">Macro-F1</div></div>
        <div class="card"><div class="num">{{ pct(bertTest.auc) }}</div><div class="lbl">ROC-AUC</div></div>
        <div class="card"><div class="num mono">{{ fmt(bert.train_sec || bert.elapsed_sec) }} s</div><div class="lbl">模型训练耗时</div></div>
      </div>
      <div ref="bertChartRef" class="chart" style="height:210px"></div>
      <table>
        <thead>
          <tr><th>模型</th><th>训练样本</th><th>测试样本</th><th>Accuracy</th><th>Macro-F1</th><th>ROC-AUC</th><th>TN</th><th>FP</th><th>FN</th><th>TP</th></tr>
        </thead>
        <tbody>
          <tr>
            <td><strong>DistilBERT 微调</strong></td>
            <td>{{ fmtInt(bertArgs.max_train) }}</td>
            <td>{{ fmtInt(bertArgs.max_eval) }}</td>
            <td>{{ pct(bertTest.accuracy) }}</td>
            <td>{{ pct(bertTest.macro_f1) }}</td>
            <td>{{ pct(bertTest.auc) }}</td>
            <td>{{ bertTest.tn }}</td><td>{{ bertTest.fp }}</td><td>{{ bertTest.fn }}</td><td>{{ bertTest.tp }}</td>
          </tr>
        </tbody>
      </table>
    </div>

    <div class="panel">
      <h3>测试集模型对比</h3>
      <div ref="chartRef" class="chart"></div>
      <table>
        <thead>
          <tr>
            <th>模型</th><th>Accuracy</th><th>Macro-F1</th>
            <th>负面 Recall</th><th>负面 PR-AUC</th><th>ROC-AUC</th>
            <th>TN</th><th>FP</th><th>FN</th><th>TP</th>
          </tr>
        </thead>
        <tbody>
          <tr v-for="r in metrics" :key="r.model">
            <td><strong>{{ modelName(r.model) }}</strong></td>
            <td>{{ pct(r.accuracy) }}</td>
            <td>{{ pct(r.macro_f1) }}</td>
            <td>{{ pct(r.recall_negative) }}</td>
            <td>{{ pct(r.pr_auc) }}</td>
            <td>{{ pct(r.roc_auc) }}</td>
            <td>{{ r.tn }}</td><td>{{ r.fp }}</td><td>{{ r.fn }}</td><td>{{ r.tp }}</td>
          </tr>
        </tbody>
      </table>
    </div>

    <div class="panel">
      <h3>文本预测 ≠ 星级弱标签：高置信度案例</h3>
      <p class="dim" style="margin:6px 0 12px">
        弱标签由星级映射（4–5 星=正面，1–2 星=负面），不是人工标注情感。
        模型特征 = TF-IDF + <strong>词典/结构分</strong>（标题、开头、结论句、Pros/Cons 计数，带否定翻转）；
        BERT 列由 DistilBERT 微调 int8 ONNX 模型对标题与正文预览逐条推理得到，与 TF-IDF 的预测结果并排呈现。
        「词典分」为结构规则给出的极性分（负=负面、正=正面），与模型对照可看出是否被词袋带偏。
      </p>
      <table>
        <thead>
          <tr>
            <th>商品</th><th>星级</th><th>弱标签</th><th>文本预测</th>
            <th>BERT 预测</th><th>正面概率</th><th>BERT 正面概率</th>
            <th>置信度</th><th>词典分</th><th>评论结构</th><th>评论标题与正文</th>
          </tr>
        </thead>
        <tbody>
          <tr v-for="(r, i) in mismatches" :key="i">
            <td><span class="pname" :title="r.product_title">{{ r.product_title || r.parent_asin }}</span></td>
            <td>{{ r.rating }}</td>
            <td>{{ sentiment(r.actual_sentiment) }}</td>
            <td><span class="tag" :class="r.predicted_sentiment === 'positive' ? 'low' : 'high'">{{ sentiment(r.predicted_sentiment) }}</span></td>
            <td v-if="r.bert_predicted_sentiment"><span class="tag" :class="r.bert_predicted_sentiment === 'positive' ? 'low' : 'high'">{{ sentiment(r.bert_predicted_sentiment) }}</span></td>
            <td v-else>—</td>
            <td>{{ pct(r.positive_probability) }}</td>
            <td>{{ r.bert_positive_probability !== '' && r.bert_positive_probability != null ? pct(r.bert_positive_probability) : '—' }}</td>
            <td>{{ pct(r.confidence) }}</td>
            <td :class="Number(r.lexicon_total) > 0 ? 'lex-pos' : 'lex-neg'">{{ fmtLex(r.lexicon_total) }}</td>
            <td>
              <span class="tag" :class="focusClass(r.review_focus)">{{ focusText(r.review_focus) }}</span>
            </td>
            <td class="dim review-text">
              <strong>{{ r.review_title }}</strong>
              <div :class="{ clipped: !expanded[i] }" class="text-body">
                {{ r.full_text || r.text_preview }}
              </div>
              <button class="link-btn" @click="toggleExpand(i)">
                {{ expanded[i] ? '收起' : '展开全文' }}
              </button>
            </td>
          </tr>
        </tbody>
      </table>
    </div>
  </div>
</template>

<script setup>
import { ref, computed, onMounted, nextTick } from 'vue'
import * as echarts from 'echarts'
import api from '../api.js'

const metrics = ref([])
const summary = ref([])
const mismatches = ref([])
const bert = ref({})
const chartRef = ref(null)
const bertChartRef = ref(null)
const bertTest = computed(() => bert.value && bert.value.test ? bert.value.test : null)
const bertArgs = computed(() => bert.value && bert.value.args ? bert.value.args : {})
const fmtInt = (v) => { const n = Number(v); return Number.isFinite(n) ? n.toLocaleString() : (v || '—') }
const expanded = ref({})
const toggleExpand = async (i) => {
  expanded.value[i] = !expanded.value[i]
  const r = mismatches.value[i]
  if (expanded.value[i] && r && !r.full_text) {
    try {
      const rows = await api.reviewText(r.user_id, r.parent_asin, r.review_title)
      if (Array.isArray(rows) && rows.length) {
        r.full_text = rows[0].text
      } else {
        r.full_text = r.text_preview
      }
    } catch (e) {
      r.full_text = r.text_preview
    }
  }
}

const fmt = (v) => { const n = Number(v); return Number.isFinite(n) ? n.toFixed(3) : v }
const pct = (v) => { const n = Number(v); return Number.isFinite(n) ? `${(n * 100).toFixed(2)}%` : v }
const arr = (d) => Array.isArray(d) ? d : []
const modelName = (v) => {
  if (!v) return '-'
  if (v.includes('logistic_regression')) return '逻辑回归+结构规则'
  if (v.includes('naive_bayes')) return '朴素贝叶斯'
  return v
}
const sentiment = (v) => v === 'positive' ? '正面' : v === 'negative' ? '负面' : v
const focusText = (v) => {
  switch (v) {
    case 'switched_product': return '换产品（先贬后褒别家）'
    case 'starts_negative': return '开头负面'
    case 'mentions_other_product': return '提到其他产品'
    default: return '单一产品'
  }
}
const focusClass = (v) => v === 'switched_product' ? 'high' : v === 'starts_negative' ? 'mid' : 'low'
const fmtLex = (v) => { const n = Number(v); return Number.isFinite(n) ? n.toFixed(1) : v }
const bestModel = computed(() => metrics.value.length ? modelName(metrics.value[0].model) : '-')

onMounted(async () => {
  try {
    const [m, s, cases, b] = await Promise.all([
      api.sentimentMetrics(), api.sentimentSummary(), api.sentimentMismatches(), api.sentimentBert()
    ])
    metrics.value = arr(m)
    summary.value = arr(s)
    mismatches.value = arr(cases)
    bert.value = b && b.test ? b : {}
    await nextTick()
    if (bertChartRef.value && bertTest.value) {
      const t = bertTest.value
      echarts.init(bertChartRef.value).setOption({
        backgroundColor: 'transparent',
        legend: { textStyle: { color: '#5a6785' } },
        grid: { left: 50, right: 20, top: 36, bottom: 30 },
        xAxis: { type: 'category', data: ['DistilBERT 微调（子集）'], axisLabel: { color: '#5a6785' } },
        yAxis: { type: 'value', min: 0, max: 1, axisLabel: { color: '#5a6785' }, splitLine: { lineStyle: { color: '#e6eaf2' } } },
        series: [
          { name: 'Macro-F1', type: 'bar', data: [Number(t.macro_f1)], itemStyle: { color: '#4f5df0', borderRadius: [6, 6, 0, 0] } },
          { name: 'Accuracy', type: 'bar', data: [Number(t.accuracy)], itemStyle: { color: '#f59e0b', borderRadius: [6, 6, 0, 0] } },
          { name: 'ROC-AUC', type: 'bar', data: [Number(t.auc)], itemStyle: { color: '#10b981', borderRadius: [6, 6, 0, 0] } }
        ]
      })
    }
    if (chartRef.value && metrics.value.length) {
      const rows = metrics.value
      echarts.init(chartRef.value).setOption({
        backgroundColor: 'transparent',
        legend: { textStyle: { color: '#5a6785' } },
        grid: { left: 50, right: 20, top: 36, bottom: 30 },
        xAxis: {
          type: 'category',
          data: rows.map(r => modelName(r.model)),
          axisLabel: { color: '#5a6785' }
        },
        yAxis: {
          type: 'value', min: 0, max: 1,
          axisLabel: { color: '#5a6785' },
          splitLine: { lineStyle: { color: '#e6eaf2' } }
        },
        series: [
          { name: 'Macro-F1', type: 'bar', data: rows.map(r => Number(r.macro_f1)), itemStyle: { color: '#4f5df0', borderRadius: [6, 6, 0, 0] } },
          { name: '负面 Recall', type: 'bar', data: rows.map(r => Number(r.recall_negative)), itemStyle: { color: '#f59e0b', borderRadius: [6, 6, 0, 0] } },
          { name: 'PR-AUC', type: 'bar', data: rows.map(r => Number(r.pr_auc)), itemStyle: { color: '#10b981', borderRadius: [6, 6, 0, 0] } }
        ]
      })
    }
  } catch (e) {
    console.error(e)
  }
})
</script>

<style scoped>
.cards { display: grid; grid-template-columns: repeat(4, 1fr); gap: 12px; margin: 14px 0; }
.card { background: var(--panel); border: 1px solid var(--border); border-radius: 12px; padding: 14px; text-align: center; }
.card.warn .num { color: #d97706; }
.num { font-size: 22px; font-weight: 800; color: var(--brand); }
.num.mono { font-size: 17px; }
.lbl { font-size: 11.5px; color: var(--text-3); margin-top: 4px; }
.chart { height: 260px; margin-bottom: 8px; }
.pname { display: inline-block; max-width: 240px; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; vertical-align: bottom; }
.review-text { max-width: 520px; white-space: normal; line-height: 1.5; }
.text-body { white-space: pre-wrap; word-break: break-word; }
.text-body.clipped {
  max-height: 120px;
  overflow: hidden;
  mask-image: linear-gradient(180deg, #000 60%, transparent 100%);
  -webkit-mask-image: linear-gradient(180deg, #000 60%, transparent 100%);
}
.link-btn {
  background: none;
  border: none;
  color: var(--brand, #4f5df0);
  cursor: pointer;
  padding: 4px 0 0;
  font-size: 12px;
  text-decoration: underline;
}
.tag { display: inline-block; min-width: 42px; text-align: center; padding: 2px 8px; border-radius: 6px; font-size: 11.5px; white-space: nowrap; }
.tag.low { background: #dcfce7; color: #166534; }
.tag.high { background: #fee2e2; color: #991b1b; }
.tag.mid { background: #fef3c7; color: #92400e; }
.lex-pos { color: #166534; font-weight: 600; }
.lex-neg { color: #991b1b; font-weight: 600; }
</style>
