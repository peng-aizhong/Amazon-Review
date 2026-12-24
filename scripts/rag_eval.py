#!/usr/bin/env python3
"""RAG 检索/问答质量评测（可复现）。

用法：
  /d/python311/python.exe scripts/rag_eval.py build
  /d/python311/python.exe scripts/rag_eval.py run --base http://localhost:8085 --topk 8

测试集覆盖 6 类查询（报告要求）：
  asin_exact    ASIN 精确查询（含"有哪些主要问题/评价怎么样/质量风险"）
  attr_cn       中文属性查询（续航/音质/质量 + 口语表达）
  brand_cn      品牌+品类词定位（无 ASIN）
  compare       双商品对比
  multi_turn    多轮指代（第 1 轮给商品，第 2 轮只说"它"）
  recommend     推荐解释

标注口径（弱标注、可复现）：
  gold_review_ids 由规则给出，并在 eval_set.jsonl 里注明规则：
    - problem/risk: 该 ASIN 的低分评论（rating <= 2）
    - review_any  : 该 ASIN helpful_vote 最高的前 12 条评论
    - attr:<kw>   : 该 ASIN 评论正文包含属性关键词的评论（空则回退 helpful top 8）
  这是"规则弱标注"，不是人工逐条标注；正式报告中应如实说明，并抽样复核。
"""
import argparse
import hashlib
import json
import math
import os
import re
import sys
import time
import urllib.request
from collections import Counter, defaultdict

import pyarrow.parquet as pq

BASE_DIR = r"D:\AmazonReviews"
REVIEWS = os.path.join(BASE_DIR, r"data\collect\processed\reviews_clean.parquet")
PRODUCTS = os.path.join(BASE_DIR, r"data\collect\processed\product_metadata.parquet")
EVAL_DIR = os.path.join(BASE_DIR, r"experiments\rag_eval")
EVAL_SET = os.path.join(EVAL_DIR, "eval_set.jsonl")
EVAL_OUT = os.path.join(EVAL_DIR, "eval_results.json")

ATTR_KW = {
    "battery": ["battery", "charge", "charging", "battery life", "dies", "recharge"],
    "sound": ["sound", "audio", "volume", "bass", "speaker", "music"],
    "quality": ["quality", "broke", "broken", "defect", "durable", "cheap", "flimsy"],
}
# 品类英文词 → 中文问法（与 QueryNormalizer.categoryDict 对齐）
CATEGORY_PAIRS = [
    ("charger", "充电器"), ("cable", "数据线"), ("headphone", "耳机"), ("earbuds", "耳机"),
    ("speaker", "音箱"), ("keyboard", "键盘"), ("mouse", "鼠标"), ("projector", "投影仪"),
    ("camera", "相机"), ("radio", "收音机"), ("monitor", "显示器"), ("adapter", "适配器"),
    ("case", "保护壳"), ("stand", "支架"), ("webcam", "摄像头"),
]


ACCESSORY_WORDS = ["mount", "splitter", "stand", "holder", "case", "cover", "cable",
                   "adapter", "battery", "charger", "remote", "glass", "skin", "sleeve",
                   "sticker", "dock", "organizer", "privacy", "filter", "replacement",
                   "backpack", "wall"]


def load_data():
    rev_t = pq.read_table(REVIEWS, columns=["review_id", "parent_asin", "rating", "title",
                                           "text", "helpful_vote"])
    prod_t = pq.read_table(PRODUCTS, columns=["parent_asin", "title", "store", "main_category",
                                             "average_rating", "rating_number"])
    revs = rev_t.to_pylist()
    prods = {}
    for r in prod_t.to_pylist():
        # 注意：product_metadata 中 store 值带外层双引号（"PHIXERO"），先规范化
        r["store"] = (r.get("store") or "").strip().strip('"').strip()
        prods[r["parent_asin"]] = r
    by_asin = defaultdict(list)
    for r in revs:
        by_asin[r["parent_asin"]].append(r)
    return revs, prods, by_asin


def top_helpful(rows, n=8):
    return [r["review_id"] for r in sorted(rows, key=lambda x: -(x["helpful_vote"] or 0))[:n]]


def low_rating_rows(rows):
    return sorted([r for r in rows if (r["rating"] or 5) <= 2.0],
                  key=lambda x: -(x["helpful_vote"] or 0))


def kw_rows(rows, kws, n=8):
    hit = [r for r in rows if any(k in (r["text"] or "").lower() for k in kws)]
    hit.sort(key=lambda x: -(x["helpful_vote"] or 0))
    return [r["review_id"] for r in hit][:n]


def build():
    os.makedirs(EVAL_DIR, exist_ok=True)
    revs, prods, by_asin = load_data()
    print(f"[data] reviews={len(revs)} products={len(prods)}")

    # 候选商品：评论数 >= 20 且低分评论 >= 3
    cands = []
    for asin, rows in by_asin.items():
        if len(rows) >= 20 and len(low_rating_rows(rows)) >= 3 and asin in prods:
            cands.append(asin)
    cands.sort(key=lambda a: -len(by_asin[a]))
    print(f"[cand] >=20 reviews & >=3 low-rating: {len(cands)}")
    # 取前 30 个中的 10 个（步长取样，避免全是最热商品）
    picks = [cands[i * max(1, len(cands) // 10)] for i in range(10)]
    picks = list(dict.fromkeys(picks))[:10]

    items = []

    # ---- 1) ASIN 精确查询（10 条）----
    for i, asin in enumerate(picks[:10]):
        rows = by_asin[asin]
        low = low_rating_rows(rows)
        if i < 5:
            items.append({
                "id": f"asin_problem_{i+1}", "category": "asin_exact",
                "question": f"{asin} 这款商品有哪些主要问题？",
                "context_asin": "", "expected_asin": asin,
                "gold_review_ids": [r["review_id"] for r in low][:8],
                "gold_note": "该 ASIN 低分评论(rating<=2) 按 helpful 取前 8",
            })
        elif i < 7:
            items.append({
                "id": f"asin_review_{i+1}", "category": "asin_exact",
                "question": f"{asin} 的用户评价怎么样？",
                "context_asin": "", "expected_asin": asin,
                "gold_review_ids": top_helpful(rows, 8),
                "gold_note": "该 ASIN helpful_vote 前 8 评论",
            })
        else:
            items.append({
                "id": f"asin_risk_{i+1}", "category": "asin_exact",
                "question": f"{asin} 存在质量风险吗？",
                "context_asin": "", "expected_asin": asin,
                "gold_review_ids": [r["review_id"] for r in low][:8],
                "gold_note": "该 ASIN 低分评论(rating<=2) 按 helpful 取前 8",
            })

    # ---- 2) 中文属性查询（6 条，带 context_asin）----
    attr_qs = [
        ("battery", "它的电池续航怎么样？"),
        ("battery", "电池能用多久？"),
        ("sound", "它的音质怎么样？"),
        ("sound", "听歌效果如何？"),
        ("quality", "这款商品的做工质量怎么样？"),
        ("quality", "容不容易坏？"),
    ]
    for i, (kw, q) in enumerate(attr_qs):
        asin = picks[i % len(picks)]
        rows = by_asin[asin]
        gold = kw_rows(rows, ATTR_KW[kw], 8) or top_helpful(rows, 8)
        items.append({
            "id": f"attr_{kw}_{i+1}", "category": "attr_cn",
            "question": q, "context_asin": asin, "expected_asin": asin,
            "gold_review_ids": gold,
            "gold_note": f"该 ASIN 评论含关键词 {ATTR_KW[kw]}" if kw_rows(rows, ATTR_KW[kw])
                         else "回退 helpful 前 8",
        })

    # ---- 3) 品牌 + 品类词定位（3 条，无 ASIN）----
    # store 去引号后在标题中且品类词命中；优先选 store 出现少的（定位歧义小）
    store_freq = Counter((p.get("store") or "").lower() for p in prods.values())
    brand_items = []
    used_store = set()
    for asin in cands:
        p = prods[asin]
        store = p.get("store") or ""
        title = (p.get("title") or "").lower()
        if not store or store in used_store:
            continue
        if store.lower() not in title:
            continue
        pair = next(((w, cn) for w, cn in CATEGORY_PAIRS if w in title), None)
        if not pair:
            continue
        # 排除"含品类词的配件"（如 Monitor Wall Mount / Monitor Splitter），保证期望商品是主品类
        acc = [a for a in ACCESSORY_WORDS if a != pair[0]]
        if any(a in title for a in acc):
            continue
        if store_freq[store.lower()] > 20:
            continue
        brand_items.append((asin, store, pair[0], pair[1], len(title)))
        used_store.add(store)
        if len(brand_items) >= 3:
            break
    brand_items.sort(key=lambda x: x[4])
    for i, (asin, store, word, cn, _) in enumerate(brand_items):
        rows = by_asin[asin]
        items.append({
            "id": f"brand_{i+1}", "category": "brand_cn",
            "question": f"{store} 的{cn}怎么样？",
            "context_asin": "", "expected_asin": asin,
            "gold_review_ids": top_helpful(rows, 8),
            "gold_note": f"品牌+品类定位：{store} + {cn}（期望 ASIN={asin}）",
        })

    # ---- 4) 双商品对比（2 条）----
    for i in range(2):
        a, b = picks[i], picks[i + 5]
        gold = list(dict.fromkeys(top_helpful(by_asin[a], 4) + top_helpful(by_asin[b], 4)))
        items.append({
            "id": f"compare_{i+1}", "category": "compare",
            "question": f"{a} 和 {b} 哪个更好？",
            "context_asin": "", "expected_asin": a,
            "expected_asins": [a, b],
            "gold_review_ids": gold,
            "gold_note": "两商品 helpful 前 4 合并（共 8）",
        })

    # ---- 5) 多轮指代（2 商品 × 2 轮 = 4 条）----
    for i in range(2):
        asin = picks[i + 2]
        sid = "eval-sess-" + hashlib.md5(asin.encode()).hexdigest()[:8]
        rows = by_asin[asin]
        items.append({
            "id": f"multi_{i+1}_t1", "category": "multi_turn", "session_id": sid,
            "question": f"{asin} 这款商品怎么样？",
            "context_asin": "", "expected_asin": asin,
            "gold_review_ids": top_helpful(rows, 8),
            "gold_note": "第1轮：ASIN 显式",
            "expect_context_asin": asin,
        })
        items.append({
            "id": f"multi_{i+1}_t2", "category": "multi_turn", "session_id": sid,
            "question": "它的用户评价怎么样？",
            "context_asin": "", "expected_asin": asin,
            "gold_review_ids": top_helpful(rows, 8),
            "gold_note": "第2轮：指代'它'，应沿用上文商品",
            "expect_context_asin": asin,
        })

    # ---- 6) 推荐解释（2 条）----
    for i in range(2):
        asin = picks[i + 4]
        items.append({
            "id": f"recommend_{i+1}", "category": "recommend",
            "question": f"为什么推荐 {asin} 这款商品？",
            "context_asin": "", "expected_asin": asin,
            "gold_review_ids": top_helpful(by_asin[asin], 12),
            "gold_note": "该 ASIN helpful 前 12 评论",
        })

    with open(EVAL_SET, "w", encoding="utf-8") as f:
        for it in items:
            f.write(json.dumps(it, ensure_ascii=False) + "\n")
    cats = Counter(it["category"] for it in items)
    print(f"[eval_set] {len(items)} queries -> {EVAL_SET}")
    print("[categories]", dict(cats))


# ---------------- 评测 ----------------
def call_ask(base, payload, timeout=180):
    req = urllib.request.Request(
        base.rstrip("/") + "/api/rag/ask",
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json"},
    )
    t0 = time.time()
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        body = json.loads(resp.read().decode("utf-8"))
    return body["data"], time.time() - t0


def dcg_binary(rels):
    return sum(r / math.log2(i + 2) for i, r in enumerate(rels))


def eval_one(it, data):
    ev = data.get("evidence") or []
    rids = [e["id"][4:] for e in ev if e.get("doc_type") == "review" and e["id"].startswith("rev:")]
    gold = set(it.get("gold_review_ids") or [])
    k = 8
    rels = [1 if r in gold else 0 for r in rids[:k]]
    inter = len(set(rids[:k]) & gold)
    rec = inter / len(gold) if gold else None
    hit_at_k = 1.0 if inter > 0 else 0.0
    prec = inter / k if k else None
    mrr = None
    for idx, r in enumerate(rels):
        if r:
            mrr = 1.0 / (idx + 1)
            break
    mrr = mrr or 0.0
    idcg = dcg_binary([1] * min(k, len(gold))) if gold else 0.0
    ndcg = (dcg_binary(rels) / idcg) if idcg > 0 else None

    exp = it.get("expected_asin") or ""
    same_asin_ratio = None
    if exp and ev:
        same_asin_ratio = sum(1 for e in ev if e.get("asin") == exp) / len(ev)
    prods = [p.get("asin") for p in (data.get("products") or [])]
    product_hit = None
    exp_asins = it.get("expected_asins") or ([exp] if exp else [])
    if exp_asins:
        product_hit = all(a in prods for a in exp_asins)

    # 引用准确性：回答中的 [证据N] 是否都指向存在的证据
    cites = [int(x) for x in re.findall(r"证据(\d+)", data.get("answer") or "")]
    cite_ok = None
    if cites:
        cite_ok = sum(1 for n in cites if 1 <= n <= len(ev)) / len(cites)
    # 抽取式忠实性：引用行的文本是否来自对应证据正文/标题
    faithful = None
    if cites and data.get("mode") == "extractive_fallback":
        ans_lines = (data.get("answer") or "").splitlines()
        hit, total = 0, 0
        for n in cites:
            total += 1
            if not (1 <= n <= len(ev)):
                continue
            e = ev[n - 1]
            body = (e.get("body") or e.get("text") or "").strip()
            title = (e.get("title") or "").strip()
            line = next((l for l in ans_lines if f"证据{n}" in l), "")
            frag = (title[:20] if title else body[:20])
            if frag and (frag in line or body[:20] in line):
                hit += 1
        faithful = hit / total if total else None

    ctx = data.get("context_asin") or ""
    ctx_ok = None
    if it.get("expect_context_asin"):
        ctx_ok = ctx == it["expect_context_asin"]

    return {
        "recall": rec, "hit_at_k": hit_at_k, "precision": prec, "mrr": mrr, "ndcg": ndcg,
        "same_asin_ratio": same_asin_ratio, "product_hit": product_hit,
        "citation_accuracy": cite_ok, "faithfulness_extractive": faithful,
        "context_ok": ctx_ok,
        "n_evidence": len(ev), "n_reviews": len(rids),
        "intent": data.get("intent"), "mode": data.get("mode"),
        "context_asin": ctx, "located_by": data.get("located_by"),
    }


def mean(vals):
    vals = [v for v in vals if v is not None]
    return sum(vals) / len(vals) if vals else None


def run(base, topk, out, mode="rrf"):
    items = [json.loads(l) for l in open(EVAL_SET, encoding="utf-8") if l.strip()]
    results = []
    for it in items:
        payload = {"question": it["question"], "topK": topk, "retrieval_mode": mode}
        sid = it.get("session_id")
        if sid:
            payload["session_id"] = sid
        if it.get("context_asin"):
            payload["context_asin"] = it["context_asin"]
        try:
            data, secs = call_ask(base, payload)
            m = eval_one(it, data)
            m["latency_s"] = round(secs, 2)
            m["error"] = None
        except Exception as e:  # noqa
            m = {"error": repr(e), "latency_s": None}
        m.update({"id": it["id"], "category": it["category"], "question": it["question"]})
        results.append(m)
        r = m
        print(f"{it['id']:22s} ev={r.get('n_evidence')} hit@8={fmt(r.get('hit_at_k'))} R@8={fmt(r.get('recall'))} "
              f"P@8={fmt(r.get('precision'))} MRR={fmt(r.get('mrr'))} "
              f"same_asin={fmt(r.get('same_asin_ratio'))} ctx={r.get('context_asin')}")

    def agg(rows):
        keys = ["recall", "hit_at_k", "precision", "mrr", "ndcg", "same_asin_ratio", "product_hit",
                "citation_accuracy", "faithfulness_extractive", "context_ok", "latency_s"]
        return {k: (round(mean([r.get(k) for r in rows]), 4) if mean([r.get(k) for r in rows]) is not None else None)
                for k in keys} | {"n": len(rows),
                                  "errors": sum(1 for r in rows if r.get("error"))}

    summary = {"overall": agg(results)}
    for cat in sorted(set(r["category"] for r in results)):
        summary[cat] = agg([r for r in results if r["category"] == cat])

    os.makedirs(EVAL_DIR, exist_ok=True)
    with open(out, "w", encoding="utf-8") as f:
        json.dump({"retrieval_mode": mode, "summary": summary, "results": results},
                  f, ensure_ascii=False, indent=2)
    print("\n=== SUMMARY ===")
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    print(f"saved -> {out}")


def fmt(v):
    return "  -  " if v is None else f"{v:.3f}"


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8")
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("build")
    rp = sub.add_parser("run")
    rp.add_argument("--base", default="http://localhost:8085")
    rp.add_argument("--topk", type=int, default=8)
    rp.add_argument("--out", default=None)
    rp.add_argument("--mode", default="rrf",
                    choices=["bm25", "vec", "rrf", "rrf_rerank"])
    a = ap.parse_args()
    if a.cmd == "build":
        build()
    else:
        out = a.out or (EVAL_OUT if a.mode == "rrf"
                        else os.path.join(EVAL_DIR, f"eval_results_{a.mode}.json"))
        run(a.base, a.topk, out, a.mode)
