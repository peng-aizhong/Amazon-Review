<template>
  <div>
    <h2>GraphSAGE 图分析</h2>
    <p class="hint">从 50 万条"用户—商品"关系中学习用户行为向量，并检验学习效果</p>

    <div v-if="!loaded" class="dim">加载中…</div>

    <template v-if="loaded && g">
      <!-- 核心结果 -->
      <div class="panel hero">
        <h3>学习效果：AUC = {{ g.test_edge_auc }}</h3>
        <svg viewBox="0 0 720 120" width="100%" class="diagram">
          <rect x="40" y="34" width="640" height="28" rx="14" fill="#e6eaf2"/>
          <rect x="40" y="34" :width="640 * g.test_edge_auc" height="28" rx="14" fill="var(--brand)"/>
          <line x1="360" y1="26" x2="360" y2="70" stroke="#b9c2d8" stroke-width="1.5" stroke-dasharray="4 3"/>
          <line x1="488" y1="26" x2="488" y2="70" stroke="#b9c2d8" stroke-width="1.5" stroke-dasharray="4 3"/>
          <line :x1="40 + 640 * g.test_edge_auc" y1="18" :x2="40 + 640 * g.test_edge_auc" y2="78" stroke="#1a2236" stroke-width="2.5"/>
          <text :x="40 + 640 * g.test_edge_auc" y="13" text-anchor="middle" font-size="15" font-weight="700" fill="#1a2236">{{ g.test_edge_auc }}</text>
          <text x="360" y="88" text-anchor="middle" font-size="12" fill="#5a6785">随机猜 = 0.50</text>
          <text x="488" y="88" text-anchor="middle" font-size="12" fill="#5a6785">及格线 = 0.70</text>
          <text x="40" y="110" font-size="11" fill="#8b97ad">0</text>
          <text x="680" y="110" text-anchor="end" font-size="11" fill="#8b97ad">1.0 满分</text>
        </svg>
        <div class="run-chips">
          <span class="chip-lbl">3 次训练结果</span>
          <span class="chip" v-for="(auc, seed) in g.test_edge_auc_per_seed" :key="seed">{{ auc }}</span>
          <span class="chip-note">换随机种子重跑 3 次，结果接近 = 稳定</span>
        </div>
      </div>

      <!-- 图关系 + 模型 -->
      <div class="grid-2">
        <div class="panel">
          <h3>图关系：用户与商品</h3>
          <svg viewBox="0 0 560 292" width="100%" class="diagram">
            <text x="100" y="22" text-anchor="middle" font-size="12" fill="#8b97ad">用户</text>
            <text x="424" y="22" text-anchor="middle" font-size="12" fill="#8b97ad">商品</text>

            <path d="M116 60 Q259 34 402 60" fill="none" stroke="#c9d2e3" stroke-width="1.5"/>
            <path d="M116 60 Q259 88 402 120" fill="none" stroke="#c9d2e3" stroke-width="1.5"/>
            <path d="M116 120 Q259 82 402 60" fill="none" stroke="#4f5df0" stroke-width="2.2"/>
            <path d="M116 120 L402 120" fill="none" stroke="#4f5df0" stroke-width="2.2"/>
            <path d="M116 120 Q259 152 402 180" fill="none" stroke="#4f5df0" stroke-width="2.2"/>
            <path d="M116 180 Q259 148 402 120" fill="none" stroke="#c9d2e3" stroke-width="1.5"/>
            <path d="M116 180 Q259 190 402 180" fill="none" stroke="#c9d2e3" stroke-width="1.5"/>
            <path d="M116 240 Q259 216 402 180" fill="none" stroke="#c9d2e3" stroke-width="1.5"/>
            <path d="M116 240 Q259 252 402 240" fill="none" stroke="#c9d2e3" stroke-width="1.5"/>

            <circle cx="100" cy="60" r="16" fill="#eef0ff" stroke="#4f5df0" stroke-width="1.5"/>
            <circle cx="100" cy="120" r="18" fill="#4f5df0" stroke="#4f5df0" stroke-width="1.5"/>
            <circle cx="100" cy="180" r="16" fill="#eef0ff" stroke="#4f5df0" stroke-width="1.5"/>
            <circle cx="100" cy="240" r="16" fill="#eef0ff" stroke="#4f5df0" stroke-width="1.5"/>
            <text x="100" y="125" text-anchor="middle" font-size="11" fill="#fff">目标</text>

            <rect x="402" y="45" width="44" height="30" rx="8" fill="#e6fafd" stroke="#06b6d4" stroke-width="1.5"/>
            <rect x="402" y="105" width="44" height="30" rx="8" fill="#e6fafd" stroke="#06b6d4" stroke-width="1.5"/>
            <rect x="402" y="165" width="44" height="30" rx="8" fill="#e6fafd" stroke="#06b6d4" stroke-width="1.5"/>
            <rect x="402" y="225" width="44" height="30" rx="8" fill="#e6fafd" stroke="#06b6d4" stroke-width="1.5"/>
            <text x="424" y="65" text-anchor="middle" font-size="11" fill="#5a6785">商品</text>
            <text x="424" y="125" text-anchor="middle" font-size="11" fill="#5a6785">商品</text>
            <text x="424" y="185" text-anchor="middle" font-size="11" fill="#5a6785">商品</text>
            <text x="424" y="245" text-anchor="middle" font-size="11" fill="#5a6785">商品</text>

            <text x="259" y="288" text-anchor="middle" font-size="11" fill="#8b97ad">连线 = 买过 / 评论过</text>
          </svg>
          <div class="legend-row">
            <span class="lg"><i class="sw" style="background:#4f5df0"></i>目标用户的关联</span>
            <span class="lg"><i class="sw" style="background:#c9d2e3"></i>其他关联</span>
          </div>
          <p class="caption">买过同款商品的用户在图上"距离近"，GraphSAGE 据此给他们生成相近的向量</p>
          <p class="caption dim">本图数据规模：{{ fmt(g.users) }} 用户 × 商品共 {{ fmt(live?.edge_rows) }} 条关联（图中为结构示意）</p>
        </div>

        <div>
          <div class="panel">
            <h3>模型怎么工作</h3>
            <svg viewBox="0 0 560 96" width="100%" class="diagram">
              <g>
                <rect x="10" y="30" width="110" height="38" rx="8" fill="var(--panel-2)" stroke="var(--border)"/>
                <text x="65" y="53" text-anchor="middle" font-size="12" fill="var(--text)">用户 + 商品</text>
              </g>
              <line x1="124" y1="49" x2="156" y2="49" stroke="#b9c2d8" stroke-width="2"/>
              <path d="M150 43 L160 49 L150 55" fill="none" stroke="#b9c2d8" stroke-width="2" stroke-linecap="round"/>
              <g>
                <rect x="162" y="30" width="132" height="38" rx="8" fill="var(--panel-2)" stroke="var(--border)"/>
                <text x="228" y="53" text-anchor="middle" font-size="12" fill="var(--text)">GraphSAGE × 2 层</text>
              </g>
              <line x1="298" y1="49" x2="330" y2="49" stroke="#b9c2d8" stroke-width="2"/>
              <path d="M324 43 L334 49 L324 55" fill="none" stroke="#b9c2d8" stroke-width="2" stroke-linecap="round"/>
              <g>
                <rect x="336" y="30" width="96" height="38" rx="8" fill="var(--panel-2)" stroke="var(--border)"/>
                <text x="384" y="53" text-anchor="middle" font-size="12" fill="var(--text)">64 维向量</text>
              </g>
              <line x1="436" y1="49" x2="468" y2="49" stroke="#b9c2d8" stroke-width="2"/>
              <path d="M462 43 L472 49 L462 55" fill="none" stroke="#b9c2d8" stroke-width="2" stroke-linecap="round"/>
              <g>
                <rect x="474" y="30" width="78" height="38" rx="8" fill="var(--panel-2)" stroke="var(--border)"/>
                <text x="513" y="53" text-anchor="middle" font-size="12" fill="var(--text)">算相似度</text>
              </g>
              <text x="280" y="88" text-anchor="middle" font-size="11" fill="#8b97ad">每个人最终得到 64 个数字（行为向量）</text>
            </svg>
          </div>

          <div class="panel">
            <h3>怎么打分（数据划分）</h3>
            <svg viewBox="0 0 560 92" width="100%" class="diagram">
              <rect x="10" y="16" width="416" height="30" rx="6" fill="var(--brand)"/>
              <rect x="426" y="16" width="52" height="30" fill="#06b6d4"/>
              <rect x="478" y="16" width="52" height="30" rx="6" fill="#f59e0b"/>
              <text x="218" y="36" text-anchor="middle" font-size="13" fill="#fff">训练 80%</text>
              <text x="440" y="66" text-anchor="middle" font-size="12" fill="#5a6785">验证 10%</text>
              <text x="518" y="66" text-anchor="middle" font-size="12" fill="#5a6785">测试 10%</text>
              <text x="10" y="88" font-size="11" fill="#8b97ad">用没见过的 10% 考试，避免"背答案"</text>
            </svg>
          </div>
        </div>
      </div>

      <!-- 注意 -->
      <div class="panel">
        <h3>注意</h3>
        <div class="notes">
          <div class="note"><span class="dot"></span>分数只表示行为相似度，<b>不能当作刷评判定</b></div>
          <div class="note"><span class="dot"></span>与早期数字不能直接对比（训练数据量不同）</div>
          <div class="note"><span class="dot"></span>负样本 = 用户 × 非真实商品边（二部图约束，已排除全部已知真实边）</div>
        </div>
      </div>
    </template>

    <div v-if="loaded && !g" class="dim">数据加载失败：后端 /api/experiments 无响应</div>
  </div>
</template>

<script setup>
import { ref, onMounted } from 'vue'
import api from '../api.js'

const g = ref(null)
const live = ref(null)
const loaded = ref(false)

const fmt = (v) => (v == null ? '-' : Number(v).toLocaleString())

onMounted(async () => {
  try {
    const d = await api.experiments()
    g.value = d.graphsage
    live.value = d.live
  } catch (e) {
    console.error('load experiments failed', e)
  } finally {
    loaded.value = true
  }
})
</script>

<style scoped>
.hero { padding-bottom: 12px; }
.diagram { display: block; margin-top: 4px; }

.run-chips { display: flex; align-items: center; gap: 10px; margin-top: 10px; flex-wrap: wrap; }
.chip-lbl { font-size: 12px; color: var(--text-3); }
.chip {
  font-family: var(--mono); font-size: 13px; font-weight: 700;
  color: var(--brand); background: rgba(79, 93, 240, 0.10);
  border: 1px solid rgba(79, 93, 240, 0.25);
  padding: 3px 12px; border-radius: 999px;
}
.chip-note { font-size: 12px; color: var(--text-3); }

.grid-2 { display: grid; grid-template-columns: 1fr 1fr; gap: 14px; }
@media (max-width: 1100px) { .grid-2 { grid-template-columns: 1fr; } }

.legend-row { display: flex; gap: 16px; margin-top: 6px; }
.lg { display: inline-flex; align-items: center; gap: 6px; font-size: 12px; color: var(--text-3); }
.sw { width: 12px; height: 12px; border-radius: 3px; display: inline-block; }
.caption { color: var(--text-3); font-size: 12px; margin: 6px 0 0; line-height: 1.7; }

.notes { display: flex; flex-direction: column; gap: 10px; }
.note {
  display: flex; align-items: center; gap: 10px;
  font-size: 13px; color: var(--text-2);
}
.note b { color: var(--text); }
.dot {
  width: 8px; height: 8px; border-radius: 50%;
  background: var(--brand); flex-shrink: 0;
}
</style>
