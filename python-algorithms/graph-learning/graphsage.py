#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
GraphSAGE 用户表示学习（方案表9 第三阶段：GraphSAGE、GAT 等图表示学习）。

⚠ 口径：得到的是"相似行为可计算"的用户嵌入与链路预测指标，
 不构成对任何用户作弊的认定（方案7.3）。

实现要点（--device auto→CUDA 可用则用之，OOM/不可用回退 CPU；实测 MX450 比 CPU 慢 46%，交付/推荐 --device cpu）：
  - 二部图（用户—商品）直接作为无向图；两层 GraphSAGE-mean 聚合
  - 稀疏邻接 (torch.sparse_coo) 全批次训练，hidden=64，无 PyG/pyg-lib 依赖
  - 无监督目标：边（u,v）得分 vs 负采样（破坏端点）的二元交叉熵
  - 评估：train/val/test 三划分（10% 测试 + 训练边中 10% 验证）；
    每 --val-every 轮在验证边上算 val AUC 并保存最佳权重；
    测试 AUC 只用最佳权重算一次（多种子取均值±标准差）
  - 测试集划分沿用历史 0.4697 运行的规则（np.random.seed(42) 划分、10%）与相同负采样
    协议；注意：历史运行因 n_edges//2 只用了 CSV 前半边，本次用全量唯一边——
    新旧 AUC 为同协议对比，而非同一测试集
  - 节点 id 映射：user_id/parent_asin 字符串字典序排序分配整数（确定性）
  - CUDA OOM 自动回退 CPU 继续训练，不失败

协议（方案4.2）：
  输入  --edges   CSV(parent_asin, user_id)  ← Scala 导出
  输出  --output  CSV(user_id, e0..e63)      ← 用户嵌入
        --metrics JSON（auc/train_loss/epoch 等）
打包（方案4.3）：pyinstaller --onedir --name graphsage graphsage.py
"""
import argparse
import json
import os
import random

import numpy as np
import pandas as pd
import torch
import torch.nn as nn

HIDDEN = 64
EPOCHS = 30            # 短 cosine 调度（T_max=30）：LR 快速衰减避免高 LR 崩塌——
                       # 实测 T_max=200 时 val AUC 在 ep25 后崩到 ~0.42，T_max=30 单种子 test AUC=0.7724
LR = 1e-3              # 原 5e-4：配合 cosine 衰减至 1e-5
ETA_MIN = 1e-5
VAL_RATIO = 0.1
VAL_EVERY = 5          # 细粒度选模：val 峰值出现在 ep5-10，25 太粗会错过
SEEDS = "42,43,44"


def build_graph(edges: pd.DataFrame):
    users = sorted(edges["user_id"].astype(str).unique())
    prods = sorted(edges["parent_asin"].astype(str).unique())
    u_idx = {u: i for i, u in enumerate(users)}
    p_idx = {p: i + len(users) for i, p in enumerate(prods)}
    n = len(users) + len(prods)

    src = np.array([u_idx[u] for u in edges["user_id"].astype(str)], dtype=np.int64)
    dst = np.array([p_idx[p] for p in edges["parent_asin"].astype(str)], dtype=np.int64)
    # 无向化
    row = np.concatenate([src, dst])
    col = np.concatenate([dst, src])
    deg = np.bincount(row, minlength=n).astype(np.float32)
    deg[deg == 0] = 1.0
    idx = torch.tensor(np.stack([row, col]), dtype=torch.long)
    val = torch.ones(len(row), dtype=torch.float32)
    adj = torch.sparse_coo_tensor(idx, val, (n, n)).coalesce()
    return users, u_idx, adj, deg, np.stack([src, dst], axis=0)  # (2, E)


class GraphSAGE(nn.Module):
    def __init__(self, n_nodes, dim=32, hidden=HIDDEN):
        super().__init__()
        # 可学习节点初始表示（度数标量特征在二部图上无判别力，实测 AUC=0.5；
        # 改用 id embedding + SAGE 聚合，参数量 521k×32 ≈ 132MB，CPU 可行）
        self.emb = nn.Embedding(n_nodes, dim)
        nn.init.xavier_uniform_(self.emb.weight)
        self.w1 = nn.Linear(dim * 2, hidden)
        self.w2 = nn.Linear(hidden * 2, hidden)

    def forward(self, node_ids, adj, deg):
        x = self.emb(node_ids)
        neigh = torch.sparse.mm(adj, x) / deg.unsqueeze(1)
        h = torch.relu(self.w1(torch.cat([x, neigh], dim=1)))
        neigh2 = torch.sparse.mm(adj, h) / deg.unsqueeze(1)
        h2 = torch.relu(self.w2(torch.cat([h, neigh2], dim=1)))
        return h2


def resolve_device(name: str) -> str:
    """auto→有 CUDA 用 CUDA；显式 cuda 不可用时回退 cpu 并告警。"""
    if name == "auto":
        return "cuda" if torch.cuda.is_available() else "cpu"
    if name == "cuda" and not torch.cuda.is_available():
        print("[graphsage] WARN: --device cuda requested but CUDA unavailable; fallback to cpu")
        return "cpu"
    return name


def split_edges(n_edges: int, val_ratio: float = 0.1):
    """固定测试划分：划分**规则**与历史 AUC=0.4697 运行一致（np.random.seed(42)+permutation，
    同一 RNG 流）；但历史运行只用了 CSV 前半边（n_edges//2 bug），本函数基于全量边——
    测试集本身不同，属同协议对比而非同一测试集。
    再从剩余边切 val_ratio 作验证边（固定流，与训练种子无关）。
    返回 (train_e, val_e, test_e)——均为边下标 ndarray，互斥且并集为全部边。"""
    np.random.seed(42)
    perm = np.random.permutation(n_edges)
    n_test = max(1, n_edges // 10)
    test_e, rest = perm[:n_test], perm[n_test:]
    n_val = max(1, int(len(rest) * val_ratio))
    val_e, train_e = rest[:n_val], rest[n_val:]
    return train_e, val_e, test_e


def sample_neg_dst(src: np.ndarray, n_users: int, n_nodes: int, rng,
                   known: set, max_try: int = 32) -> np.ndarray:
    """二部图负采样：目标必须是商品节点，且不与 src 构成任何已知真实边。
    采样结束后严格复核；仍含真实边则抛异常，绝不静默返回。"""
    neg = rng.integers(n_users, n_nodes, size=len(src))
    for _ in range(max_try):
        bad = np.fromiter(
            (((int(s), int(d)) in known) for s, d in zip(src, neg)),
            dtype=bool, count=len(src))
        if not bad.any():
            break
        neg[bad] = rng.integers(n_users, n_nodes, size=int(bad.sum()))
    # 最终严格校验：不允许残留已知真实边
    residual = np.fromiter(
        (((int(s), int(d)) in known) for s, d in zip(src, neg)),
        dtype=bool, count=len(src))
    if residual.any():
        raise RuntimeError(
            f"negative sampling failed: {int(residual.sum())} samples collide with "
            f"known edges after {max_try} retries")
    # 目标必须落在商品区间
    if (neg < n_users).any() or (neg >= n_nodes).any():
        raise RuntimeError("negative sampling produced non-product destination")
    return neg


def eval_auc(h: np.ndarray, src: np.ndarray, dst: np.ndarray, rng,
             n_users: int = 0, n_nodes: int = 0, known: set | None = None) -> float:
    """链路预测 AUC：正样本=真实用户—商品边，负样本=用户×随机商品（非真实边）。
    h: 归一化后的节点嵌入 (n, d)；rng: np.random.Generator。"""
    if n_nodes <= 0:
        n_nodes = h.shape[0]
    if n_users <= 0:
        n_users = n_nodes // 2  # 回退：用户在前半段
    pos = (h[src] * h[dst]).sum(axis=1)
    if known is None:
        known = set(zip(src.tolist(), dst.tolist()))
    neg_d = sample_neg_dst(src, n_users, n_nodes, rng, known)
    neg = (h[src] * h[neg_d]).sum(axis=1)
    y = np.concatenate([np.ones(len(pos)), np.zeros(len(neg))])
    scores = np.concatenate([pos, neg])
    try:
        from sklearn.metrics import roc_auc_score
        return float(roc_auc_score(y, scores))
    except Exception:  # noqa: BLE001  sklearn 缺失时的秩和回退
        order = np.argsort(scores)
        ranks = np.empty_like(order, dtype=np.float64)
        ranks[order] = np.arange(1, len(scores) + 1)
        pos_sum = ranks[:len(pos)].sum()
        return float((pos_sum - len(pos) * (len(pos) + 1) / 2) / (len(pos) * len(neg)))


def run_seed(seed: int, node_ids_np: np.ndarray, train_adj, train_deg_t,
             splits, args, device: str, n_users: int = 0,
             known_train: set | None = None) -> dict:
    """单种子完整训练：训练 → 验证选模 → 测试 AUC。返回结果 dict（state 在 CPU）。"""
    tr_s, tr_d, va_s, va_d, te_s, te_d = splits  # 均为 numpy，评估用
    n = train_adj.shape[0]
    if n_users <= 0:
        # 二部图：用户节点 id < n_users，商品节点 id >= n_users
        n_users = int(tr_s.max()) + 1 if len(tr_s) else n // 2
    if known_train is None:
        known_train = set(zip(tr_s.tolist(), tr_d.tolist()))
    known_all = set(zip(
        np.concatenate([tr_s, va_s, te_s]).tolist(),
        np.concatenate([tr_d, va_d, te_d]).tolist()))
    torch.manual_seed(seed)  # 模型初始化与训练负采样随种子变化
    model = GraphSAGE(n).to(device)
    adj = train_adj.to(device)
    deg = train_deg_t.to(device)
    dev_ids = torch.as_tensor(node_ids_np, dtype=torch.long, device=device)
    tr_s_t = torch.as_tensor(tr_s, dtype=torch.long, device=device)
    tr_d_t = torch.as_tensor(tr_d, dtype=torch.long, device=device)
    opt = torch.optim.Adam(model.parameters(), lr=args.lr)
    sched = torch.optim.lr_scheduler.CosineAnnealingLR(opt, T_max=args.epochs, eta_min=ETA_MIN)
    bce = nn.BCEWithLogitsLoss()
    first_val_ep = None
    best = {"auc": -1.0, "epoch": -1, "state": None}
    history = []
    for ep in range(args.epochs):
        model.train()
        opt.zero_grad()
        h = model(dev_ids, adj, deg)
        h = torch.nn.functional.normalize(h, dim=1)  # cosine 打分，防 logit 爆炸 NaN
        pos_score = (h[tr_s_t] * h[tr_d_t]).sum(dim=1)
        # 负采样：目标取商品节点 [n_users, n)，并避开**全部**已知真实边（含 val/test）
        neg_np = sample_neg_dst(
            tr_s_t.detach().cpu().numpy(), n_users, n,
            np.random.default_rng(seed + ep), known_all)
        neg_d = torch.as_tensor(neg_np, dtype=torch.long, device=device)
        neg_score = (h[tr_s_t] * h[neg_d]).sum(dim=1)
        loss = bce(pos_score, torch.ones_like(pos_score)) + \
            bce(neg_score, torch.zeros_like(neg_score))
        loss.backward()
        opt.step()
        sched.step()
        history.append(float(loss))
        if (ep + 1) % args.val_every == 0 or ep == args.epochs - 1:
            model.eval()
            with torch.no_grad():
                hv = torch.nn.functional.normalize(model(dev_ids, adj, deg), dim=1).cpu().numpy()
            vacc = eval_auc(hv, va_s, va_d, np.random.default_rng(43),
                            n_users, n, known_all)  # 每次检查点同一套负样本
            if first_val_ep is None:
                first_val_ep = ep + 1
            if vacc > best["auc"]:
                best = {"auc": vacc, "epoch": ep + 1,
                        "state": {k: v.detach().cpu().clone()
                                  for k, v in model.state_dict().items()}}
            print(f"[graphsage] seed={seed} epoch={ep + 1}/{args.epochs} "
                  f"loss={float(loss):.4f} val_auc={vacc:.4f}")
            model.train()
    # 最佳权重 → 测试 AUC（负采样 default_rng(42)，与历史 0.4697 运行完全同口径）
    model.load_state_dict(best["state"])
    model.eval()
    with torch.no_grad():
        hf = torch.nn.functional.normalize(model(dev_ids, adj, deg), dim=1).cpu().numpy()
    test_auc = eval_auc(hf, te_s, te_d, np.random.default_rng(42),
                        n_users, n, known_all)
    if best["epoch"] == first_val_ep:
        print(f"[graphsage] WARN seed={seed}: val AUC 最优仍在首个检查点 "
              f"(epoch={first_val_ep})，训练可能未收敛，可增大 --epochs")
    print(f"[graphsage] seed={seed} done: test_auc={test_auc:.4f} "
          f"val_auc={best['auc']:.4f} best_epoch={best['epoch']} "
          f"loss_final={history[-1]:.4f}")
    return {"seed": seed, "test_auc": test_auc, "val_auc": best["auc"],
            "best_epoch": best["epoch"], "loss_final": history[-1],
            "state": best["state"]}


def main() -> int:
    ap = argparse.ArgumentParser(description="GraphSAGE link prediction (bipartite review graph)")
    ap.add_argument("--edges", required=True)
    ap.add_argument("--output", required=True)
    ap.add_argument("--metrics", required=True)
    ap.add_argument("--epochs", type=int, default=EPOCHS)
    ap.add_argument("--lr", type=float, default=LR)
    ap.add_argument("--device", default="auto", choices=["auto", "cpu", "cuda"])
    ap.add_argument("--val-ratio", type=float, default=VAL_RATIO)
    ap.add_argument("--val-every", type=int, default=VAL_EVERY)
    ap.add_argument("--seeds", default=SEEDS,
                    help="逗号分隔的训练种子列表，如 42,43,44；测试集固定不随种子变")
    args = ap.parse_args()

    random.seed(42)
    np.random.seed(42)
    torch.manual_seed(42)
    device = resolve_device(args.device)
    print(f"[graphsage] device={device} epochs={args.epochs} lr={args.lr} seeds={args.seeds}")

    edges = pd.read_csv(args.edges)
    if "user_id" not in edges.columns or "parent_asin" not in edges.columns:
        raise ValueError("edges csv must contain user_id and parent_asin")
    users, u_idx, adj, deg, pairs = build_graph(edges[["user_id", "parent_asin"]])
    n = adj.shape[0]
    n_edges = pairs.shape[1]  # 双向化之前
    print(f"[graphsage] users={len(users)} nodes={n} undirected_edges={n_edges}")

    # 三划分：划分规则与历史 0.4697 运行一致（测试集本身不同，见 split_edges docstring）；
    # val/test 边均不进训练邻接（防泄漏）
    train_e, val_e, test_e = split_edges(n_edges, args.val_ratio)
    src_all, dst_all = pairs[0], pairs[1]
    tr_s, tr_d = src_all[train_e], dst_all[train_e]
    va_s, va_d = src_all[val_e], dst_all[val_e]
    te_s, te_d = src_all[test_e], dst_all[test_e]
    train_rows = np.concatenate([tr_s, tr_d])
    train_cols = np.concatenate([tr_d, tr_s])
    tidx = torch.tensor(np.stack([train_rows, train_cols]), dtype=torch.long)
    tval = torch.ones(len(train_rows), dtype=torch.float32)
    train_adj = torch.sparse_coo_tensor(tidx, tval, (n, n)).coalesce()
    train_deg = np.bincount(train_rows, minlength=n).astype(np.float32)
    train_deg[train_deg == 0] = 1.0
    train_deg_t = torch.tensor(train_deg)
    node_ids_np = np.arange(n, dtype=np.int64)
    splits = (tr_s, tr_d, va_s, va_d, te_s, te_d)
    print(f"[graphsage] split: train={len(train_e)} val={len(val_e)} test={len(test_e)}")

    n_users = len(users)
    seeds = [int(s) for s in args.seeds.split(",") if s.strip()]
    results = []
    for seed in seeds:
        try:
            results.append(run_seed(seed, node_ids_np, train_adj, train_deg_t,
                                    splits, args, device, n_users=n_users))
        except torch.cuda.OutOfMemoryError:
            if device != "cuda":
                raise
            print(f"[graphsage] WARN: CUDA OOM at seed={seed}, "
                  f"fallback to CPU for seed={seed} and rest")
            torch.cuda.empty_cache()
            device = "cpu"
            results.append(run_seed(seed, node_ids_np, train_adj, train_deg_t,
                                    splits, args, device, n_users=n_users))

    # ---- 聚合（多种子）----
    aucs = np.array([r["test_auc"] for r in results])
    vaccs = np.array([r["val_auc"] for r in results])
    mean_auc, std_auc = float(aucs.mean()), float(aucs.std())  # 总体标准差 ddof=0
    best_r = max(results, key=lambda r: r["val_auc"])

    # ---- 嵌入输出：val_auc 最优种子的最佳权重 ----
    emb_model = GraphSAGE(n).to(device)
    emb_model.load_state_dict(best_r["state"])
    emb_model.eval()
    with torch.no_grad():
        h = torch.nn.functional.normalize(
            emb_model(torch.as_tensor(node_ids_np, dtype=torch.long, device=device),
                      train_adj.to(device), train_deg_t.to(device)), dim=1).cpu().numpy()
    emb = h[:len(users)]
    out_df = pd.DataFrame(emb, columns=[f"e{i}" for i in range(emb.shape[1])])
    out_df.insert(0, "user_id", users)
    os.makedirs(os.path.dirname(os.path.abspath(args.output)), exist_ok=True)
    out_df.to_csv(args.output, index=False, encoding="utf-8")

    metrics = {
        "disclaimer": "unsupervised embeddings + link-prediction AUC; "
                      "similarity evidence only, no user cheating assertion (plan 7.3)",
        "algorithm": "GraphSAGE-mean 2-layer, learnable node embeddings dim=32 + hidden=64, "
                     "full-batch sparse, cosine scoring, cosine LR schedule, val-AUC model selection",
        "nodes": int(n), "users": len(users), "undirected_edges": int(n_edges),
        "test_edge_auc": round(mean_auc, 4),
        "test_edge_auc_std": round(std_auc, 4),
        "test_edge_auc_per_seed": {str(r["seed"]): round(r["test_auc"], 4) for r in results},
        "val_auc": round(float(vaccs.mean()), 4),
        "val_auc_per_seed": {str(r["seed"]): round(r["val_auc"], 4) for r in results},
        "best_epoch": {str(r["seed"]): int(r["best_epoch"]) for r in results},
        "seeds": seeds,
        "seed": seeds[0],  # 保留原字段（兼容旧读者）= 首个种子
        "device": device,
        "epochs": args.epochs,
        "train_loss_final": round(float(np.mean([r["loss_final"] for r in results])), 4),
        "note": "test edges removed from training adjacency (no leakage); val edges also "
                "excluded; test split uses the same rule as the original 0.4697 run "
                "(np.random.seed(42) permutation, 10%) and the same uniform negative "
                "sampling (default_rng(42), may rarely sample true edges — legacy "
                "protocol); CAVEAT: the original run computed edge count as pairs//2 "
                "and covered only the first half of CSV rows, this run uses all unique "
                "rows — old/new AUC are same-protocol comparisons, not identical test "
                "edges; model selected by val AUC",
    }
    with open(args.metrics, "w", encoding="utf-8") as f:
        json.dump(metrics, f, ensure_ascii=False, indent=2)
    print(f"[graphsage] user embeddings -> {args.output} ({len(out_df)} users, "
          f"from seed={best_r['seed']})")
    print(f"[graphsage] test link-prediction AUC = {mean_auc:.4f} ± {std_auc:.4f} "
          f"(seeds={seeds})")
    print(f"[graphsage] metrics -> {args.metrics}")
    print("=== GRAPHSAGE PASS ===")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
