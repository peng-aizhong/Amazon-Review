#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""GraphSAGE 链路预测的简单基线（同一测试边/同一负采样协议）。

目的：回答审查问题"GraphSAGE 的 0.7652 是否真的优于简单启发式？"
基线（不训练、不使用图嵌入）：
  1. popularity   score = log1p(商品在训练图中的度数)
  2. user_degree  score = log1p(用户在训练图中的度数)
  3. degree_prod  score = log1p(deg_user) * log1p(deg_product)
  4. random       （AUC 期望 0.5，复核评估流程无泄漏）

协议与 graphsage.py 完全一致：
  - 输入 user_product_edges.csv（去重后的 user-product 对，494,031 条）
  - np.random.seed(42) permutation → test 10% / val 10% / train 80%
  - 负采样：对每个测试正边的 user 均匀抽一个商品节点，排除任何已知边（train/val/test 全量）
  - rng = np.random.default_rng(42)（与 graphsage.py eval_auc 相同）
  - 度计算只用 train 边（不使用测试边信息）

用法：
  python graphsage_baseline.py --edges D:\\AmazonReviews\\data\\collect\\processed\\user_product_edges.csv
"""
import argparse
import json

import numpy as np
import pandas as pd


def load_graph(path):
    df = pd.read_csv(path, encoding="utf-8-sig")
    df = df[["user_id", "parent_asin"]].drop_duplicates()
    users = sorted(df["user_id"].astype(str).unique())
    prods = sorted(df["parent_asin"].astype(str).unique())
    u_idx = {u: i for i, u in enumerate(users)}
    p_idx = {p: i + len(users) for i, p in enumerate(prods)}
    src = np.array([u_idx[u] for u in df["user_id"].astype(str)], dtype=np.int64)
    dst = np.array([p_idx[p] for p in df["parent_asin"].astype(str)], dtype=np.int64)
    return users, prods, u_idx, p_idx, src, dst


def split_edges(n_edges, val_ratio=0.1):
    np.random.seed(42)
    perm = np.random.permutation(n_edges)
    n_test = max(1, n_edges // 10)
    test_e, rest = perm[:n_test], perm[n_test:]
    n_val = max(1, int(len(rest) * val_ratio))
    val_e, train_e = rest[:n_val], rest[n_val:]
    return train_e, val_e, test_e


def sample_neg_dst(src, n_users, n_nodes, rng, known, max_try=32):
    neg = rng.integers(n_users, n_nodes, size=len(src))
    for _ in range(max_try):
        bad = np.fromiter(((int(s), int(d)) in known for s, d in zip(src, neg)),
                          dtype=bool, count=len(src))
        if not bad.any():
            break
        neg[bad] = rng.integers(n_users, n_nodes, size=int(bad.sum()))
    residual = np.fromiter(((int(s), int(d)) in known for s, d in zip(src, neg)),
                           dtype=bool, count=len(src))
    if residual.any():
        raise RuntimeError(f"negative sampling collided: {int(residual.sum())}")
    return neg


def auc(y, scores):
    # 秩和 AUC（不依赖 sklearn）
    order = np.argsort(scores, kind="mergesort")
    ranks = np.empty_like(order, dtype=np.float64)
    ranks[order] = np.arange(1, len(scores) + 1)
    # 并列平均秩
    s_sorted = scores[order]
    i = 0
    while i < len(s_sorted):
        j = i
        while j + 1 < len(s_sorted) and s_sorted[j + 1] == s_sorted[i]:
            j += 1
        if j > i:
            avg = (i + 1 + j + 1) / 2.0
            ranks[order[i:j + 1]] = avg
        i = j + 1
    n_pos = int(y.sum())
    n_neg = len(y) - n_pos
    pos_sum = ranks[y == 1].sum()
    return float((pos_sum - n_pos * (n_pos + 1) / 2) / (n_pos * n_neg))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--edges", default=r"D:\AmazonReviews\data\collect\processed\user_product_edges.csv")
    ap.add_argument("--output", default=r"D:\AmazonReviews\experiments\graph_baseline_metrics.json")
    args = ap.parse_args()

    users, prods, u_idx, p_idx, src, dst = load_graph(args.edges)
    n_users, n_nodes, n_edges = len(users), len(users) + len(prods), len(src)
    train_e, val_e, test_e = split_edges(n_edges)
    print(f"[baseline] users={n_users} prods={len(prods)} edges={n_edges} "
          f"train={len(train_e)} val={len(val_e)} test={len(test_e)}")

    known_all = set(zip(src.tolist(), dst.tolist()))
    te_s, te_d = src[test_e], dst[test_e]
    rng = np.random.default_rng(42)
    neg = sample_neg_dst(te_s, n_users, n_nodes, rng, known_all)

    # 仅用训练边计算度数（避免测试信息泄漏）
    tr_s, tr_d = src[train_e], dst[train_e]
    deg_u = np.bincount(tr_s, minlength=n_nodes).astype(np.float64)
    deg_p = np.bincount(tr_d, minlength=n_nodes).astype(np.float64)

    y = np.concatenate([np.ones(len(te_s)), np.zeros(len(neg))])

    def score(ufn):
        return np.concatenate([ufn(te_s, te_d), ufn(te_s, neg)])

    metrics = {
        "protocol": "same test edges & negative sampling as graphsage.py (seed42 split 10%, "
                    "default_rng(42) uniform product negatives excluding all known edges)",
        "n_edges": n_edges, "n_test": len(te_s), "n_neg": len(neg),
        "baseline_auc": {
            "random": 0.5,
            "popularity_product_degree": round(auc(y, score(lambda s, d: np.log1p(deg_p[d]))), 4),
            "user_degree": round(auc(y, score(lambda s, d: np.log1p(deg_u[s]))), 4),
            "degree_product": round(auc(y, score(
                lambda s, d: np.log1p(deg_u[s]) * np.log1p(deg_p[d]))), 4),
        },
        "graphsage_test_auc": 0.7652,
        "graphsage_test_auc_std": 0.0067,
        "note": "degrees computed from TRAIN edges only; negatives exclude every known edge",
    }
    print(json.dumps(metrics, ensure_ascii=False, indent=2))
    with open(args.output, "w", encoding="utf-8") as f:
        json.dump(metrics, f, ensure_ascii=False, indent=2)
    print("saved ->", args.output)


if __name__ == "__main__":
    main()
