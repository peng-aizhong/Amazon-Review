#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""GraphSAGE 两种负采样协议对比：uniform（原协议） vs popularity-matched。

背景：uniform 负采样下商品流行度基线 AUC=0.9162 远高于 GraphSAGE 0.7652
（graphsage_baseline.py）。本脚本在 popularity-matched 负采样协议下重评估
GraphSAGE（复用 data/model_output/user_embeddings.csv）与流行度基线，看
GraphSAGE 是否学到超出流行度的结构信息。

协议：
  - 同一 test 边（seed42 permutation 10%）
  - uniform negatives：与 graphsage.py 相同（default_rng(42)，排除全部已知边）
  - popularity-matched negatives：按训练商品度分布 p(d) ∝ deg_train(d) 抽负例商品，
    排除已知边；基线期望 AUC≈0.5
输出：experiments/graphsage_protocol_comparison.json
"""
import json

import numpy as np
import pandas as pd

EDGES = r"D:\AmazonReviews\data\collect\processed\user_product_edges.csv"
EMB = r"D:\AmazonReviews\data\model_output\user_embeddings.csv"
OUT = r"D:\AmazonReviews\experiments\graphsage_protocol_comparison.json"


def auc_from_scores(pos_scores, neg_scores):
    y = np.concatenate([np.ones(len(pos_scores)), np.zeros(len(neg_scores))])
    scores = np.concatenate([pos_scores, neg_scores])
    order = np.argsort(scores, kind="mergesort")
    ranks = np.empty_like(order, dtype=np.float64)
    ranks[order] = np.arange(1, len(scores) + 1)
    ss = scores[order]
    i = 0
    while i < len(ss):
        j = i
        while j + 1 < len(ss) and ss[j + 1] == ss[i]:
            j += 1
        if j > i:
            ranks[order[i:j + 1]] = (i + 1 + j + 1) / 2.0
        i = j + 1
    n_pos = int(y.sum())
    n_neg = len(y) - n_pos
    return float((ranks[y == 1].sum() - n_pos * (n_pos + 1) / 2) / (n_pos * n_neg))


def sample_neg(src, n_users, n_nodes, rng, known, probs=None, max_try=50):
    def draw(m):
        if probs is None:
            return rng.integers(n_users, n_nodes, size=m)
        return rng.choice(n_nodes - n_users, size=m, p=probs) + n_users

    neg = draw(len(src))
    for _ in range(max_try):
        bad = np.fromiter(((int(s), int(d)) in known for s, d in zip(src, neg)),
                          dtype=bool, count=len(src))
        if not bad.any():
            break
        neg[bad] = draw(int(bad.sum()))
    return neg


def main():
    df = pd.read_csv(EDGES, encoding="utf-8-sig")[["user_id", "parent_asin"]].drop_duplicates()
    users = sorted(df["user_id"].astype(str).unique())
    prods = sorted(df["parent_asin"].astype(str).unique())
    u_idx = {u: i for i, u in enumerate(users)}
    p_idx = {p: i + len(users) for i, p in enumerate(prods)}
    src = np.array([u_idx[u] for u in df["user_id"].astype(str)], dtype=np.int64)
    dst = np.array([p_idx[p] for p in df["parent_asin"].astype(str)], dtype=np.int64)
    n_users, n_nodes, n_edges = len(users), len(users) + len(prods), len(src)

    np.random.seed(42)
    perm = np.random.permutation(n_edges)
    n_test = max(1, n_edges // 10)
    test_e = perm[:n_test]
    rest = perm[n_test:]
    n_val = max(1, int(len(rest) * 0.1))
    train_e = rest[n_val:]  # 与 graphsage.split_edges 一致：剩余边先切 val 再为 train

    known_all = set(zip(src.tolist(), dst.tolist()))
    te_s, te_d = src[test_e], dst[test_e]

    deg_p = np.bincount(dst[train_e], minlength=n_nodes).astype(np.float64)
    # 嵌入
    emb_df = pd.read_csv(EMB, encoding="utf-8-sig")
    dim_cols = [c for c in emb_df.columns if c.startswith("e")]
    emb_df["user_id"] = emb_df["user_id"].astype(str)
    emb_df = emb_df[emb_df["user_id"].isin(u_idx)]
    H = np.zeros((n_nodes, len(dim_cols)), dtype=np.float32)
    ids = emb_df["user_id"].map(u_idx).to_numpy()
    H[ids] = emb_df[dim_cols].to_numpy(dtype=np.float32)
    # 商品节点嵌入置 0（只评估用户侧向量与 0 的内积？GraphSAGE 模型通过 SAGE 聚合生成商品表示；
    # 导出文件只含用户嵌入 → 商品表示用“其邻居用户嵌入均值”近似（与 SAGE-mean 同构））
    prod_deg_all = np.bincount(dst, minlength=n_nodes).astype(np.float64)
    # 商品表示 = 训练边邻居的用户嵌入均值
    from collections import defaultdict
    acc = np.zeros_like(H)
    for s, d in zip(src[train_e], dst[train_e]):
        acc[d] += H[s]
    for d in range(n_users, n_nodes):
        if prod_deg_all[d] > 0:
            H[d] = acc[d] / prod_deg_all[d]

    def norm(X):
        n = np.linalg.norm(X, axis=1, keepdims=True)
        n[n == 0] = 1
        return X / n

    Hn = norm(H)

    def emb_score(s, d):
        return (Hn[s] * Hn[d]).sum(axis=1)

    probs = deg_p[n_users:]
    probs = probs / probs.sum()

    rng_u = np.random.default_rng(42)
    neg_u = sample_neg(te_s, n_users, n_nodes, rng_u, known_all)
    rng_p = np.random.default_rng(42)
    neg_p = sample_neg(te_s, n_users, n_nodes, rng_p, known_all, probs=probs)

    res = {"protocol": "same test edges & split as graphsage.py", "n_test": int(len(te_s))}
    for name, neg in [("uniform_negatives", neg_u), ("popularity_matched_negatives", neg_p)]:
        pop = {
            "popularity_baseline": auc_from_scores(np.log1p(deg_p[te_d]), np.log1p(deg_p[neg])),
            "graphsage_embeddings": auc_from_scores(emb_score(te_s, te_d), emb_score(te_s, neg)),
        }
        res[name] = {k: round(v, 4) for k, v in pop.items()}
        print(name, res[name])
    # 说明：user_embeddings.csv 为旧单次导出（非 3-seed 平均），仅作协议对比参考
    res["note"] = ("graphsage_embeddings 使用 data/model_output/user_embeddings.csv（较早单次导出，"
                   "商品表示=训练邻居用户嵌入均值近似 SAGE-mean）；与 3-seed 均值 0.7652 略有差异属正常。"
                   "uniform 协议下 popularity 基线 0.9162 显著高于 GraphSAGE；"
                   "popularity-matched 协议下看 GraphSAGE 是否仍高于 0.5。")
    with open(OUT, "w", encoding="utf-8") as f:
        json.dump(res, f, ensure_ascii=False, indent=2)
    print(json.dumps(res, ensure_ascii=False, indent=2))
    print("saved ->", OUT)


if __name__ == "__main__":
    main()
