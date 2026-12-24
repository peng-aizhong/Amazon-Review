import { createRouter, createWebHistory } from 'vue-router'
import Overview from './views/Overview.vue'
import Stats from './views/Stats.vue'
import Anomaly from './views/Anomaly.vue'
import Sentiment from './views/Sentiment.vue'
import Duplicate from './views/Duplicate.vue'
import Users from './views/Users.vue'
import Graph from './views/Graph.vue'
import Risk from './views/Risk.vue'
import Clusters from './views/Clusters.vue'
import Explainability from './views/Explainability.vue'
import Trend from './views/Trend.vue'
import Alert from './views/Alert.vue'
import Jobs from './views/Jobs.vue'
import HiveSql from './views/HiveSql.vue'
import RagChat from './views/RagChat.vue'
import Agent from './views/Agent.vue'
import Compare from './views/Compare.vue'
import ProductDetail from './views/ProductDetail.vue'
import UserDetail from './views/UserDetail.vue'

const routes = [
  { path: '/', component: Overview, meta: { title: '系统总览', icon: '◈' } },
  { path: '/stats', component: Stats, meta: { title: '评论统计分析', icon: '▤' } },
  { path: '/anomaly', component: Anomaly, meta: { title: '评论异常检测', icon: '◇' } },
  { path: '/sentiment', component: Sentiment, meta: { title: '评论情感分类', icon: '✎' } },
  { path: '/duplicate', component: Duplicate, meta: { title: '近重复评论', icon: '⧉' } },
  { path: '/users', component: Users, meta: { title: '用户异常行为', icon: '◉' } },
  { path: '/graph', component: Graph, meta: { title: '用户—商品关系图', icon: '◎' } },
  { path: '/risk', component: Risk, meta: { title: '商品风险评估', icon: '▲' } },
  { path: '/clusters', component: Clusters, meta: { title: '商品 KMeans 分群', icon: '◫' } },
  { path: '/explainability', component: Explainability, meta: { title: '模型可解释性', icon: '⌕' } },
  { path: '/trend', component: Trend, meta: { title: '商品趋势预测', icon: '⌁' } },
  { path: '/alert', component: Alert, meta: { title: '实时预警', icon: '⚡' } },
  { path: '/rag', component: RagChat, meta: { title: 'RAG 智能问答', icon: '✦' } },
  { path: '/agent', component: Agent, meta: { title: '智能体 Agent', icon: '⟡' } },
  { path: '/compare', component: Compare, meta: { title: '商品对比分析', icon: '⇄' } },
  { path: '/product', component: ProductDetail, meta: { title: '商品详情分析', icon: '◍' } },
  { path: '/user', component: UserDetail, meta: { title: '用户画像详情', icon: '☺' } },
  { path: '/jobs', component: Jobs, meta: { title: '实验任务', icon: '▶' } },
  { path: '/sql', component: HiveSql, meta: { title: 'Hive 数据分析', icon: '⌗' } }
]

export default createRouter({ history: createWebHistory(), routes })
