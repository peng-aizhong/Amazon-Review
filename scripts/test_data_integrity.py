#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""数据层自动化测试：规模、主键、缺失率、口径一致性、图片覆盖。

输出 experiments/data_integrity_report.json；任一硬断言失败退出码非 0。
用法：D:\\python311\\python.exe scripts/test_data_integrity.py
"""
import json
import os
import sys

import pyarrow.parquet as pq
import pyarrow.compute as pc

DATA = r"D:\AmazonReviews\data\collect\processed"
OUT = r"D:\AmazonReviews\experiments\data_integrity_report.json"


def check(name, ok, detail=""):
    print(("PASS " if ok else "FAIL ") + name + (f"  ({detail})" if detail else ""))
    return {"name": name, "ok": bool(ok), "detail": detail}


def main():
    results = []
    rev = pq.read_table(os.path.join(DATA, "reviews_clean.parquet"),
                        columns=["review_id", "parent_asin", "user_id", "rating", "text", "title"])
    feat = pq.read_table(os.path.join(DATA, "review_text_features.parquet"),
                         columns=["review_id", "parent_asin", "user_id", "timestamp"])
    edges = pq.read_table(os.path.join(DATA, "user_product_edges.parquet"),
                          columns=["parent_asin", "user_id"])
    prod = pq.read_table(os.path.join(DATA, "product_metadata.parquet"),
                         columns=["parent_asin", "title"])
    imgs = pq.read_table(os.path.join(DATA, "product_images.parquet"),
                         columns=["parent_asin", "image_url", "is_primary"])

    n = rev.num_rows
    results.append(check("reviews 行数 = 494,476（清洗去重后）", n == 494476, f"rows={n}"))

    rids = rev["review_id"].to_pylist()
    results.append(check("review_id 非空", all(bool(x) for x in rids)))
    results.append(check("review_id 全局唯一", len(set(rids)) == n,
                         f"unique={len(set(rids))} / {n}"))
    # review_id 规则校验（抽样 200 条用同一公式重算）
    import hashlib
    sample_idx = list(range(0, n, max(1, n // 200)))[:200]

    def sha(s):
        return hashlib.sha256(s.encode("utf-8")).hexdigest()

    bad = 0
    for i in sample_idx:
        u = rev["user_id"][i].as_py() or ""
        p = rev["parent_asin"][i].as_py() or ""
        t = rev["title"][i].as_py() or ""
        x = rev["text"][i].as_py() or ""
        # timestamp 不在 rev schema 中 —— 从 features 同位置取（已校验逐行对齐）
        ts = feat["timestamp"][i].as_py()
        base = sha(f"{u}||{p}||{ts}||{t}||{x}")
        rid = rids[i]
        if not (rid == base or rid.startswith(base + "_")):
            bad += 1
    results.append(check("review_id = sha256(规则)（抽样200条）", bad == 0, f"mismatch={bad}"))

    # 缺失率
    null_text = sum(1 for v in rev["text"].to_pylist() if not v)
    null_rating = sum(1 for v in rev["rating"].to_pylist() if v is None)
    results.append(check("text 缺失率 < 1%", null_text / n < 0.01, f"null={null_text}"))
    results.append(check("rating 缺失率 < 1%", null_rating / n < 0.01, f"null={null_rating}"))

    # features 行对齐
    same_rows = (feat.num_rows == n and
                 pc.all(pc.equal(feat["user_id"], rev["user_id"])).as_py() and
                 pc.all(pc.equal(feat["parent_asin"], rev["parent_asin"])).as_py())
    results.append(check("review_text_features 与 reviews 逐行对齐", same_rows))
    feat_ids = feat["review_id"].to_pylist()
    results.append(check("features.review_id 与 reviews 同序一致", feat_ids == rids))

    # 边表口径：494,476 行 = 清洗后评论数；去重 (user,parent_asin) = 494,031
    pair = set(zip(edges["user_id"].to_pylist(), edges["parent_asin"].to_pylist()))
    results.append(check("user_product_edges 行数 = 494,476", edges.num_rows == 494476, f"rows={edges.num_rows}"))
    results.append(check("去重 (user,parent_asin) 边数 = 494,031", len(pair) == 494031,
                         f"unique={len(pair)}"))

    # 商品 / 图片
    results.append(check("products 行数 = 21,164", prod.num_rows == 21164, f"rows={prod.num_rows}"))
    prim = imgs.filter(pc.equal(imgs["is_primary"], True))  # noqa: E712
    prim_asins = set(prim["parent_asin"].to_pylist())
    results.append(check("商品主图覆盖 >= 21,000 个商品", len(prim_asins) >= 21000,
                         f"primary_asins={len(prim_asins)}"))
    bad_url = sum(1 for u in imgs["image_url"].to_pylist() if not u)
    results.append(check("图片 image_url 无空值", bad_url == 0, f"empty={bad_url}"))

    report = {
        "rows": {
            "reviews": n, "features": feat.num_rows, "edges": edges.num_rows,
            "products": prod.num_rows, "images": imgs.num_rows,
        },
        "unique_review_ids": len(set(rids)),
        "unique_user_product_edges": len(pair),
        "primary_image_products": len(prim_asins),
        "checks": results,
    }
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    with open(OUT, "w", encoding="utf-8") as f:
        json.dump(report, f, ensure_ascii=False, indent=2)
    failed = [r for r in results if not r["ok"]]
    print(f"\n{len(results) - len(failed)}/{len(results)} passed -> {OUT}")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8")
    main()
