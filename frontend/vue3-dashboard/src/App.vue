<template>
  <div class="layout">
    <aside class="sidebar">
      <div class="brand">
        <div class="brand-logo">评</div>
        <div class="brand-text">
          <div class="brand-title">电商评论可信度分析</div>
          <div class="brand-sub">商品质量风险预警系统</div>
        </div>
      </div>
      <nav>
        <router-link v-for="r in routes" :key="r.path" :to="r.path" class="nav-item">
          <span class="nav-icon">{{ r.meta.icon }}</span>
          <span class="nav-label">{{ r.meta.title }}</span>
        </router-link>
      </nav>
      <div class="footnote">
        Spark · Kafka+Flink · Vue3
        <span class="dim">Amazon Reviews 2023 Electronics</span>
      </div>
    </aside>
    <main class="content">
      <div class="topbar">
        <span class="crumb">{{ currentTitle }}</span>
        <span class="badge">历史数据回放 · 无真实标签口径</span>
      </div>
      <router-view />
    </main>
  </div>
</template>

<script setup>
import { computed } from 'vue'
import { useRoute } from 'vue-router'
const routes = [
  { path: '/', meta: { title: '系统总览', icon: '◈' } },
  { path: '/stats', meta: { title: '评论统计分析', icon: '▤' } },
  { path: '/anomaly', meta: { title: '评论异常检测', icon: '◇' } },
  { path: '/sentiment', meta: { title: '评论情感分类', icon: '✎' } },
  { path: '/duplicate', meta: { title: '近重复评论', icon: '⧉' } },
  { path: '/users', meta: { title: '用户异常行为', icon: '◉' } },
  { path: '/graph', meta: { title: '用户—商品关系图', icon: '◎' } },
  { path: '/risk', meta: { title: '商品风险评估', icon: '▲' } },
  { path: '/clusters', meta: { title: '商品 KMeans 分群', icon: '◫' } },
  { path: '/explainability', meta: { title: '模型可解释性', icon: '⌕' } },
  { path: '/trend', meta: { title: '商品趋势预测', icon: '⌁' } },
  { path: '/alert', meta: { title: '实时预警', icon: '⚡' } },
  { path: '/rag', meta: { title: 'RAG 智能问答', icon: '✦' } },
  { path: '/agent', meta: { title: '智能体 Agent', icon: '⟡' } },
  { path: '/compare', meta: { title: '商品对比分析', icon: '⇄' } },
  { path: '/product', meta: { title: '商品详情分析', icon: '◍' } },
  { path: '/user', meta: { title: '用户画像详情', icon: '☺' } },
  { path: '/jobs', meta: { title: '实验任务', icon: '▶' } },
    { path: '/sql', meta: { title: 'Hive 数据分析', icon: '⌗' } }
]
const route = useRoute()
const currentTitle = computed(() => route.meta.title || '系统总览')
</script>

<style scoped>
.layout { display: flex; height: 100%; }
.sidebar {
  width: 220px; flex-shrink: 0; background: var(--panel);
  border-right: 1px solid var(--border); padding: 16px 12px;
  display: flex; flex-direction: column;
}
.brand { display: flex; gap: 10px; align-items: center; padding: 4px 6px 14px; }
.brand-logo {
  width: 36px; height: 36px; border-radius: 10px; background: var(--grad);
  color: #fff; font-weight: 800; font-size: 16px;
  display: flex; align-items: center; justify-content: center;
}
.brand-title { font-size: 13.5px; font-weight: 750; color: var(--text); }
.brand-sub { font-size: 10.5px; color: var(--text-3); margin-top: 2px; }
nav { display: flex; flex-direction: column; gap: 4px; flex: 1; margin-top: 6px; }
.nav-item {
  display: flex; align-items: center; gap: 9px; padding: 9px 11px;
  border-radius: 9px; color: var(--text-2); text-decoration: none;
  font-size: 13px; font-weight: 550; border: 1px solid transparent;
}
.nav-item:hover { background: #eef0ff; color: var(--brand); }
.nav-item.router-link-active {
  background: linear-gradient(135deg, rgba(79,93,240,.12), rgba(59,130,246,.10));
  border-color: rgba(79,93,240,.28); color: var(--brand);
}
.footnote { font-size: 10.5px; color: var(--text-3); line-height: 1.7; padding: 10px 6px 0; border-top: 1px solid var(--border); }
.content { flex: 1; overflow: auto; padding: 0 22px 28px; }
.topbar {
  position: sticky; top: 0; z-index: 20; display: flex; justify-content: space-between;
  align-items: center; padding: 12px 0 10px; margin-bottom: 4px;
  background: linear-gradient(180deg, rgba(244,246,251,.96), rgba(244,246,251,.8) 70%, transparent);
  backdrop-filter: blur(8px);
}
.crumb { font-size: 12.5px; color: var(--text-2); }
.badge {
  font-size: 11px; color: var(--brand); font-weight: 650;
  background: rgba(79,93,240,.10); border: 1px solid rgba(79,93,240,.25);
  padding: 3px 11px; border-radius: 999px;
}
</style>
