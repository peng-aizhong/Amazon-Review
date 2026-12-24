#!/usr/bin/env python3
"""回填统一 review_id 到 processed 数据集。

统一规则（与后台 Scala `com.amazonreviews.util.ReviewId` 逐字节一致）：

    base = sha256_hex( user_id || parent_asin || timestamp || title || text )
    完全相同内容的重复记录按文件行序追加 _2、_3 ...

产出：
  1. <dst>/reviews_clean.parquet          增加 review_id 列（第一位）
  2. <dst>/review_text_features.parquet   增加同一 review_id 列（与 reviews 行一一对应）
  3. 把 <src> 其余数据文件（product_metadata/user_product_edges/*.csv）复制到 <dst>
  4. <dst>/review_id_backfill_report.json 回填统计（用于报告与审计）

用法：
  D:\\python311\\python.exe backfill_review_id.py \
      --src D:\\AmazonReviews\\data\\collect\\processed_bak \
      --dst D:\\AmazonReviews\\data\\collect\\processed
"""
import argparse
import hashlib
import json
import os
import shutil

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq


def sha256_hex(s: str) -> str:
    return hashlib.sha256(s.encode("utf-8")).hexdigest()


def read_col(table, name):
    if name not in table.column_names:
        return [""] * table.num_rows
    vals = table[name].to_pylist()
    return ["" if v is None else v for v in vals]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--src", default=r"D:\AmazonReviews\data\collect\processed_bak")
    ap.add_argument("--dst", default=r"D:\AmazonReviews\data\collect\processed")
    args = ap.parse_args()

    src, dst = args.src, args.dst
    os.makedirs(dst, exist_ok=True)

    print(f"[1/5] 读取 reviews_clean.parquet ...")
    rev = pq.read_table(os.path.join(src, "reviews_clean.parquet"))
    n = rev.num_rows
    user_ids = read_col(rev, "user_id")
    parents = read_col(rev, "parent_asin")
    stamps = [str(v) for v in (rev["timestamp"].to_pylist() if "timestamp" in rev.column_names else [0] * n)]
    titles = read_col(rev, "title")
    texts = read_col(rev, "text")

    print(f"      rows={n}, 计算 sha256 ...")
    seq: dict[str, int] = {}
    ids: list[str] = []
    dup_groups = 0
    for i in range(n):
        base = sha256_hex(f"{user_ids[i]}||{parents[i]}||{stamps[i]}||{titles[i]}||{texts[i]}")
        c = seq.get(base, 0) + 1
        seq[base] = c
        ids.append(base if c == 1 else f"{base}_{c}")
    dup_groups = sum(1 for v in seq.values() if v > 1)
    dup_extra = n - len(seq)
    assert len(set(ids)) == n, "review_id 仍有重复"
    print(f"      unique={len(seq)}, 重复内容组={dup_groups}, 消歧追加条数={dup_extra}")

    rev_out = rev
    rev_out = rev_out.append_column("review_id", pa.array(ids, type=pa.string()))
    # 把 review_id 放到第一列
    cols = ["review_id"] + [c for c in rev_out.column_names if c != "review_id"]
    rev_out = rev_out.select(cols)
    tmp = os.path.join(dst, "reviews_clean.parquet.tmp")
    pq.write_table(rev_out, tmp, compression="snappy")
    os.replace(tmp, os.path.join(dst, "reviews_clean.parquet"))
    print(f"[2/5] 写出 {dst}\\reviews_clean.parquet ({os.path.getsize(os.path.join(dst,'reviews_clean.parquet'))//1024//1024} MB)")

    print(f"[3/5] 回填 review_text_features.parquet ...")
    feat = pq.read_table(os.path.join(src, "review_text_features.parquet"))
    assert feat.num_rows == n, "review_text_features 与 reviews 行数不一致"
    # 校验按行对齐：parent_asin / user_id / timestamp 必须逐行一致
    for c in ("parent_asin", "user_id", "timestamp"):
        if c in feat.column_names and c in rev.column_names:
            same = pc.all(pc.equal(feat[c], rev[c])).as_py()
            assert same, f"features 与 reviews 在列 {c} 上未逐行对齐"
    feat_out = feat.append_column("review_id", pa.array(ids, type=pa.string()))
    cols = ["review_id"] + [c for c in feat_out.column_names if c != "review_id"]
    feat_out = feat_out.select(cols)
    tmp = os.path.join(dst, "review_text_features.parquet.tmp")
    pq.write_table(feat_out, tmp, compression="snappy")
    os.replace(tmp, os.path.join(dst, "review_text_features.parquet"))
    print(f"      写出 {dst}\\review_text_features.parquet")

    print(f"[4/5] 复制其余数据文件到 processed（product_images 保留不动）...")
    copied = []
    for name in os.listdir(src):
        if name.startswith("reviews_clean") or name.startswith("review_text_features"):
            continue
        sp, dp = os.path.join(src, name), os.path.join(dst, name)
        if os.path.isfile(sp):
            if not os.path.exists(dp) or os.path.getsize(dp) != os.path.getsize(sp):
                shutil.copy2(sp, dp)
                copied.append(name)
    print(f"      copied={copied}")

    report = {
        "rule": "sha256(user_id||parent_asin||timestamp||title||text), 重复内容按行序追加 _2/_3",
        "rows": n,
        "unique_content_groups": len(seq),
        "duplicate_content_groups": dup_groups,
        "duplicate_extra_rows": dup_extra,
        "reviews_has_review_id": "review_id" in pq.ParquetFile(os.path.join(dst, "reviews_clean.parquet")).schema_arrow.names,
        "features_has_review_id": "review_id" in pq.ParquetFile(os.path.join(dst, "review_text_features.parquet")).schema_arrow.names,
        "copied_files": copied,
    }
    with open(os.path.join(dst, "review_id_backfill_report.json"), "w", encoding="utf-8") as f:
        json.dump(report, f, ensure_ascii=False, indent=2)
    print(f"[5/5] 报告：{json.dumps(report, ensure_ascii=False)}")


if __name__ == "__main__":
    main()
