# -*- coding: utf-8 -*-
"""
Amazon Reviews 2023 - Electronics
按商品抽取约 50 万条完整评论，并匹配商品元数据，生成项目分析数据表。

运行前：
    pip install requests pyarrow

说明：
1. 评论文件扫描两遍，元数据文件扫描一遍；不会把完整 22.6GB/5.25GB 文件保存到本地。
2. 以 parent_asin 为抽取单位，入选商品的评论全部保留。
3. 最终数量是“约 50 万”，不保证恰好 500,000，因为不能截断商品评论序列。
4. 用户特征只代表入选商品范围内的评论行为。
5. 数据集没有真实虚假评论标签/商品故障标签，输出的是异常分析基础特征，不是真实标签。
"""

import csv
import hashlib
import json
import math
import os
import sqlite3
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import requests
import pyarrow as pa
import pyarrow.parquet as pq


# ======================== 可调整配置 ========================

BASE_URL = (
    "https://huggingface.co/datasets/"
    "McAuley-Lab/Amazon-Reviews-2023/resolve/main/"
)

REVIEW_URL = BASE_URL + "raw/review_categories/Electronics.jsonl"
META_URL = BASE_URL + "raw/meta_categories/meta_Electronics.jsonl"

TARGET_REVIEWS = 500_000

# 为避免一个超大商品占用大部分预算，默认不选择评论数超过该值的商品。
# 入选商品的评论仍然全部保留，不会对入选商品内部做随机截断。
MAX_REVIEWS_PER_PRODUCT = 5_000

BATCH_SIZE = 5_000
REQUEST_TIMEOUT = (30, 180)
RETRY_TIMES = 5

ROOT = Path(__file__).resolve().parent
DATA_DIR = Path(r"D:\AmazonReviews\data\collect")
RAW_DIR = DATA_DIR / "raw"
PROCESSED_DIR = DATA_DIR / "processed"
TEMP_DIR = DATA_DIR / "temp"

DB_PATH = TEMP_DIR / "collection.sqlite"

REVIEW_FIELDS = [
    "rating", "title", "text", "asin", "parent_asin",
    "user_id", "timestamp", "helpful_vote", "verified_purchase"
]

META_FIELDS = [
    "parent_asin", "main_category", "title", "average_rating",
    "rating_number", "features", "description", "price",
    "store", "categories", "details"
]

REVIEW_SCHEMA = pa.schema([
    ("rating", pa.float64()),
    ("title", pa.string()),
    ("text", pa.string()),
    ("asin", pa.string()),
    ("parent_asin", pa.string()),
    ("user_id", pa.string()),
    ("timestamp", pa.int64()),
    ("review_date", pa.string()),
    ("helpful_vote", pa.int64()),
    ("verified_purchase", pa.bool_()),
])

TEXT_SCHEMA = pa.schema([
    ("parent_asin", pa.string()),
    ("user_id", pa.string()),
    ("timestamp", pa.int64()),
    ("text_length", pa.int32()),
    ("title_length", pa.int32()),
    ("exclamation_count", pa.int32()),
    ("question_count", pa.int32()),
    ("uppercase_ratio", pa.float64()),
    ("text_sha1", pa.string()),
])

EDGE_SCHEMA = pa.schema([
    ("user_id", pa.string()),
    ("parent_asin", pa.string()),
    ("asin", pa.string()),
    ("timestamp", pa.int64()),
    ("rating", pa.float64()),
    ("verified_purchase", pa.bool_()),
    ("helpful_vote", pa.int64()),
])


# ======================== 通用工具 ========================

def log(message):
    now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    print(f"[{now}] {message}", flush=True)


def make_dirs():
    for folder in (RAW_DIR, PROCESSED_DIR, TEMP_DIR):
        folder.mkdir(parents=True, exist_ok=True)


def check_existing_outputs():
    expected = [
        RAW_DIR / "electronics_reviews_selected.jsonl",
        RAW_DIR / "electronics_metadata_selected.jsonl",
        PROCESSED_DIR / "reviews_clean.parquet",
        PROCESSED_DIR / "review_text_features.parquet",
        PROCESSED_DIR / "user_product_edges.parquet",
    ]
    existing = [str(p) for p in expected if p.exists()]
    if existing:
        print("\n检测到已有输出文件。为避免覆盖，请先备份或删除 data 文件夹后再运行：")
        for item in existing:
            print(" -", item)
        sys.exit(1)


def get_session():
    session = requests.Session()
    session.headers.update({
        "User-Agent": "Mozilla/5.0 (compatible; AmazonReviewsResearch/1.0)"
    })
    return session


def stream_lines(session, url, label):
    """HTTP 流式逐行读取。连接建立失败时重试；正文读取中断则报错，避免从头重试造成重复计数。"""
    response = None
    last_error = None

    for attempt in range(1, RETRY_TIMES + 1):
        try:
            log(f"{label}：开始连接（尝试 {attempt}/{RETRY_TIMES}）")
            response = session.get(
                url,
                stream=True,
                allow_redirects=True,
                timeout=REQUEST_TIMEOUT,
                headers={"Accept-Encoding": "identity"}
            )
            response.raise_for_status()
            break
        except Exception as exc:
            last_error = exc
            if response is not None:
                response.close()
            response = None
            if attempt < RETRY_TIMES:
                wait_seconds = min(10 * attempt, 60)
                log(f"{label}：连接失败：{exc}；{wait_seconds} 秒后重试。")
                time.sleep(wait_seconds)

    if response is None:
        raise RuntimeError(f"{label}连接失败：{last_error}")

    try:
        # 如果此处网络中断，异常直接向上抛出；不能从文件开头重放已处理的数据。
        for line in response.iter_lines(decode_unicode=False):
            if line:
                yield line
    finally:
        response.close()


def parse_json_line(line):
    try:
        return json.loads(line)
    except (json.JSONDecodeError, UnicodeDecodeError):
        return None


def as_int(value, default=0):
    try:
        return int(value) if value is not None else default
    except (TypeError, ValueError):
        return default


def as_float(value, default=None):
    try:
        return float(value) if value is not None else default
    except (TypeError, ValueError):
        return default


def as_bool(value):
    if isinstance(value, bool):
        return value
    if value is None:
        return None
    if isinstance(value, str):
        v = value.strip().lower()
        if v in ("true", "1", "yes"):
            return True
        if v in ("false", "0", "no"):
            return False
    return bool(value)


def review_date(timestamp):
    if timestamp is None:
        return None
    try:
        return datetime.fromtimestamp(
            int(timestamp) / 1000, tz=timezone.utc
        ).strftime("%Y-%m-%d")
    except (ValueError, TypeError, OverflowError, OSError):
        return None


def normalize_review(obj):
    row = {key: obj.get(key) for key in REVIEW_FIELDS}
    row["rating"] = as_float(row["rating"])
    row["timestamp"] = as_int(row["timestamp"], None)
    row["helpful_vote"] = as_int(row["helpful_vote"], 0)
    row["verified_purchase"] = as_bool(row["verified_purchase"])

    for key in ("title", "text", "asin", "parent_asin", "user_id"):
        if row[key] is not None:
            row[key] = str(row[key])

    row["review_date"] = review_date(row["timestamp"])
    return row


def write_parquet_batch(writer, rows, schema):
    if not rows:
        return
    table = pa.Table.from_pylist(rows, schema=schema)
    writer.write_table(table)


# ======================== SQLite 初始化 ========================

def init_db():
    if DB_PATH.exists():
        DB_PATH.unlink()

    conn = sqlite3.connect(DB_PATH)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.execute("PRAGMA temp_store=FILE")
    conn.execute("PRAGMA cache_size=-50000")

    conn.execute("""
        CREATE TABLE product_counts (
            parent_asin TEXT PRIMARY KEY,
            review_count INTEGER NOT NULL
        )
    """)

    conn.execute("""
        CREATE TABLE selected_products (
            parent_asin TEXT PRIMARY KEY,
            review_count INTEGER NOT NULL
        )
    """)

    conn.execute("""
        CREATE TABLE user_agg (
            user_id TEXT PRIMARY KEY,
            review_count INTEGER NOT NULL DEFAULT 0,
            rating_sum REAL NOT NULL DEFAULT 0,
            rating_sq_sum REAL NOT NULL DEFAULT 0,
            low_rating_count INTEGER NOT NULL DEFAULT 0,
            high_rating_count INTEGER NOT NULL DEFAULT 0,
            first_timestamp INTEGER,
            last_timestamp INTEGER
        )
    """)

    conn.execute("""
        CREATE TABLE product_agg (
            parent_asin TEXT PRIMARY KEY,
            review_count INTEGER NOT NULL DEFAULT 0,
            rating_sum REAL NOT NULL DEFAULT 0,
            rating_sq_sum REAL NOT NULL DEFAULT 0,
            low_rating_count INTEGER NOT NULL DEFAULT 0,
            high_rating_count INTEGER NOT NULL DEFAULT 0,
            verified_count INTEGER NOT NULL DEFAULT 0,
            verified_known_count INTEGER NOT NULL DEFAULT 0,
            first_timestamp INTEGER,
            last_timestamp INTEGER
        )
    """)

    conn.execute("""
        CREATE TABLE daily_agg (
            parent_asin TEXT NOT NULL,
            review_date TEXT NOT NULL,
            review_count INTEGER NOT NULL DEFAULT 0,
            rating_sum REAL NOT NULL DEFAULT 0,
            low_rating_count INTEGER NOT NULL DEFAULT 0,
            high_rating_count INTEGER NOT NULL DEFAULT 0,
            PRIMARY KEY(parent_asin, review_date)
        )
    """)

    conn.execute("""
        CREATE TABLE user_product (
            user_id TEXT NOT NULL,
            parent_asin TEXT NOT NULL,
            review_count INTEGER NOT NULL DEFAULT 0,
            PRIMARY KEY(user_id, parent_asin)
        )
    """)

    conn.commit()
    return conn


# ======================== 第一遍：商品评论数统计 ========================

def first_pass_count_products(session, conn):
    log("第一遍扫描：统计每个 parent_asin 的评论数量。")
    log("这一步不会保存评论正文，只更新本地 SQLite。")

    batch = {}
    valid = 0
    invalid = 0

    for line in stream_lines(session, REVIEW_URL, "评论数据第一遍"):
        obj = parse_json_line(line)
        if not isinstance(obj, dict):
            invalid += 1
            continue

        parent = obj.get("parent_asin")
        if not parent:
            invalid += 1
            continue

        parent = str(parent)
        batch[parent] = batch.get(parent, 0) + 1
        valid += 1

        if valid % 1_000_000 == 0:
            log(f"已扫描 {valid:,} 条有效评论，商品数（当前批次未完全入库）约 {len(batch):,}")
        if len(batch) >= 100_000:
            conn.executemany("""
                INSERT INTO product_counts(parent_asin, review_count)
                VALUES (?, ?)
                ON CONFLICT(parent_asin)
                DO UPDATE SET review_count = review_count + excluded.review_count
            """, list(batch.items()))
            conn.commit()
            batch.clear()

    if batch:
        conn.executemany("""
            INSERT INTO product_counts(parent_asin, review_count)
            VALUES (?, ?)
            ON CONFLICT(parent_asin)
            DO UPDATE SET review_count = review_count + excluded.review_count
        """, list(batch.items()))
        conn.commit()

    product_total = conn.execute(
        "SELECT COUNT(*) FROM product_counts"
    ).fetchone()[0]

    log(f"第一遍完成：有效评论 {valid:,}，无效/缺少商品ID记录 {invalid:,}")
    log(f"统计到商品数：{product_total:,}")
    return valid, invalid, product_total


# ======================== 商品选择 ========================

def select_products(conn):
    log("根据商品评论数选择入选商品。")
    log(f"目标评论数：{TARGET_REVIEWS:,}")
    log(f"单个商品最大评论数限制：{MAX_REVIEWS_PER_PRODUCT:,}")

    rows = conn.execute("""
        SELECT parent_asin, review_count
        FROM product_counts
        WHERE review_count <= ?
        ORDER BY parent_asin
    """, (MAX_REVIEWS_PER_PRODUCT,)).fetchall()

    # 稳定哈希排序：同一数据集重复运行会选择相同商品，不依赖文件前后位置。
    rows.sort(key=lambda x: hashlib.sha1(x[0].encode("utf-8")).hexdigest())

    chosen = []
    total = 0

    for parent, count in rows:
        if total + count <= TARGET_REVIEWS:
            chosen.append((parent, count))
            total += count
        if total >= TARGET_REVIEWS:
            break

    if not chosen:
        raise RuntimeError("没有选出商品，请检查数据或调整 MAX_REVIEWS_PER_PRODUCT。")

    conn.executemany(
        "INSERT INTO selected_products(parent_asin, review_count) VALUES (?, ?)",
        chosen
    )
    conn.commit()

    log(f"入选商品数：{len(chosen):,}")
    log(f"预计完整评论数：{total:,}")

    if total < TARGET_REVIEWS * 0.90:
        log("警告：所选完整商品评论数低于目标的 90%。可适当提高 MAX_REVIEWS_PER_PRODUCT 后重新运行。")

    return len(chosen), total


# ======================== 第二遍：抽取评论和构建特征 ========================

def second_pass_extract(session, conn):
    log("第二遍扫描：提取入选商品的全部评论。")

    selected = set(
        row[0] for row in conn.execute(
            "SELECT parent_asin FROM selected_products"
        )
    )
    log(f"内存中载入入选商品ID：{len(selected):,} 个")

    raw_path = RAW_DIR / "electronics_reviews_selected.jsonl"
    reviews_path = PROCESSED_DIR / "reviews_clean.parquet"
    text_path = PROCESSED_DIR / "review_text_features.parquet"
    edges_path = PROCESSED_DIR / "user_product_edges.parquet"

    review_writer = pq.ParquetWriter(reviews_path, REVIEW_SCHEMA, compression="snappy")
    text_writer = pq.ParquetWriter(text_path, TEXT_SCHEMA, compression="snappy")
    edge_writer = pq.ParquetWriter(edges_path, EDGE_SCHEMA, compression="snappy")

    review_batch = []
    text_batch = []
    edge_batch = []

    selected_count = 0
    invalid = 0

    user_updates = []
    product_updates = []
    daily_updates = []
    edge_updates = []
    user_product_updates = []

    try:
        with raw_path.open("w", encoding="utf-8") as raw_file:
            for line in stream_lines(session, REVIEW_URL, "评论数据第二遍"):
                obj = parse_json_line(line)
                if not isinstance(obj, dict):
                    invalid += 1
                    continue

                parent = obj.get("parent_asin")
                if not parent or str(parent) not in selected:
                    continue

                row = normalize_review(obj)
                parent = row["parent_asin"]
                user = row["user_id"]
                rating = row["rating"]
                ts = row["timestamp"]
                day = row["review_date"]

                # JSONL 只保留本项目所需字段，不保存体积较大的 images。
                raw_file.write(json.dumps(row, ensure_ascii=False) + "\n")

                review_batch.append(row)

                text = row.get("text") or ""
                title = row.get("title") or ""
                letters = [c for c in text if c.isalpha()]
                upper_count = sum(1 for c in letters if c.isupper())
                upper_ratio = upper_count / len(letters) if letters else 0.0

                text_batch.append({
                    "parent_asin": parent,
                    "user_id": user,
                    "timestamp": ts,
                    "text_length": len(text),
                    "title_length": len(title),
                    "exclamation_count": text.count("!"),
                    "question_count": text.count("?"),
                    "uppercase_ratio": upper_ratio,
                    "text_sha1": hashlib.sha1(
                        text.strip().lower().encode("utf-8")
                    ).hexdigest() if text.strip() else None,
                })

                edge_batch.append({
                    "user_id": user,
                    "parent_asin": parent,
                    "asin": row.get("asin"),
                    "timestamp": ts,
                    "rating": rating,
                    "verified_purchase": row.get("verified_purchase"),
                    "helpful_vote": row.get("helpful_vote"),
                })

                if user and rating is not None:
                    user_updates.append((
                        user, 1, rating, rating * rating,
                        1 if rating <= 2 else 0,
                        1 if rating >= 4 else 0,
                        ts, ts
                    ))
                    user_product_updates.append((user, parent, 1))

                if rating is not None:
                    product_updates.append((
                        parent, 1, rating, rating * rating,
                        1 if rating <= 2 else 0,
                        1 if rating >= 4 else 0,
                        1 if row.get("verified_purchase") is True else 0,
                        1 if row.get("verified_purchase") is not None else 0,
                        ts, ts
                    ))

                    if day:
                        daily_updates.append((
                            parent, day, 1, rating,
                            1 if rating <= 2 else 0,
                            1 if rating >= 4 else 0
                        ))

                selected_count += 1

                if len(review_batch) >= BATCH_SIZE:
                    write_parquet_batch(review_writer, review_batch, REVIEW_SCHEMA)
                    write_parquet_batch(text_writer, text_batch, TEXT_SCHEMA)
                    write_parquet_batch(edge_writer, edge_batch, EDGE_SCHEMA)
                    review_batch.clear()
                    text_batch.clear()
                    edge_batch.clear()

                if len(user_updates) >= BATCH_SIZE:
                    update_aggregates(
                        conn, user_updates, product_updates,
                        daily_updates, user_product_updates
                    )
                    user_updates.clear()
                    product_updates.clear()
                    daily_updates.clear()
                    user_product_updates.clear()

                if selected_count % 50_000 == 0:
                    log(f"已提取入选评论：{selected_count:,}")

        if review_batch:
            write_parquet_batch(review_writer, review_batch, REVIEW_SCHEMA)
            write_parquet_batch(text_writer, text_batch, TEXT_SCHEMA)
            write_parquet_batch(edge_writer, edge_batch, EDGE_SCHEMA)

        update_aggregates(
            conn, user_updates, product_updates,
            daily_updates, user_product_updates
        )

    finally:
        review_writer.close()
        text_writer.close()
        edge_writer.close()

    log(f"第二遍完成：提取评论 {selected_count:,} 条；解析失败记录 {invalid:,}")
    return selected_count, invalid


def update_aggregates(conn, user_rows, product_rows, daily_rows, user_product_rows):
    if user_rows:
        conn.executemany("""
            INSERT INTO user_agg(
                user_id, review_count, rating_sum, rating_sq_sum,
                low_rating_count, high_rating_count,
                first_timestamp, last_timestamp
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(user_id) DO UPDATE SET
                review_count = review_count + excluded.review_count,
                rating_sum = rating_sum + excluded.rating_sum,
                rating_sq_sum = rating_sq_sum + excluded.rating_sq_sum,
                low_rating_count = low_rating_count + excluded.low_rating_count,
                high_rating_count = high_rating_count + excluded.high_rating_count,
                first_timestamp = CASE
                    WHEN first_timestamp IS NULL THEN excluded.first_timestamp
                    WHEN excluded.first_timestamp IS NULL THEN first_timestamp
                    ELSE MIN(first_timestamp, excluded.first_timestamp) END,
                last_timestamp = CASE
                    WHEN last_timestamp IS NULL THEN excluded.last_timestamp
                    WHEN excluded.last_timestamp IS NULL THEN last_timestamp
                    ELSE MAX(last_timestamp, excluded.last_timestamp) END
        """, user_rows)

    if product_rows:
        conn.executemany("""
            INSERT INTO product_agg(
                parent_asin, review_count, rating_sum, rating_sq_sum,
                low_rating_count, high_rating_count,
                verified_count, verified_known_count,
                first_timestamp, last_timestamp
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(parent_asin) DO UPDATE SET
                review_count = review_count + excluded.review_count,
                rating_sum = rating_sum + excluded.rating_sum,
                rating_sq_sum = rating_sq_sum + excluded.rating_sq_sum,
                low_rating_count = low_rating_count + excluded.low_rating_count,
                high_rating_count = high_rating_count + excluded.high_rating_count,
                verified_count = verified_count + excluded.verified_count,
                verified_known_count = verified_known_count + excluded.verified_known_count,
                first_timestamp = CASE
                    WHEN first_timestamp IS NULL THEN excluded.first_timestamp
                    WHEN excluded.first_timestamp IS NULL THEN first_timestamp
                    ELSE MIN(first_timestamp, excluded.first_timestamp) END,
                last_timestamp = CASE
                    WHEN last_timestamp IS NULL THEN excluded.last_timestamp
                    WHEN excluded.last_timestamp IS NULL THEN last_timestamp
                    ELSE MAX(last_timestamp, excluded.last_timestamp) END
        """, product_rows)

    if daily_rows:
        conn.executemany("""
            INSERT INTO daily_agg(
                parent_asin, review_date, review_count, rating_sum,
                low_rating_count, high_rating_count
            ) VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT(parent_asin, review_date) DO UPDATE SET
                review_count = review_count + excluded.review_count,
                rating_sum = rating_sum + excluded.rating_sum,
                low_rating_count = low_rating_count + excluded.low_rating_count,
                high_rating_count = high_rating_count + excluded.high_rating_count
        """, daily_rows)

    if user_product_rows:
        conn.executemany("""
            INSERT INTO user_product(user_id, parent_asin, review_count)
            VALUES (?, ?, ?)
            ON CONFLICT(user_id, parent_asin)
            DO UPDATE SET review_count = review_count + excluded.review_count
        """, user_product_rows)

    conn.commit()


# ======================== 元数据匹配 ========================

def extract_metadata(session, conn):
    log("扫描商品元数据文件，只保留入选 parent_asin。")

    selected = set(
        row[0] for row in conn.execute(
            "SELECT parent_asin FROM selected_products"
        )
    )

    raw_path = RAW_DIR / "electronics_metadata_selected.jsonl"
    parquet_path = PROCESSED_DIR / "product_metadata.parquet"

    schema = pa.schema([
        ("parent_asin", pa.string()),
        ("main_category", pa.string()),
        ("title", pa.string()),
        ("average_rating", pa.float64()),
        ("rating_number", pa.int64()),
        ("features", pa.string()),
        ("description", pa.string()),
        ("price", pa.string()),
        ("store", pa.string()),
        ("categories", pa.string()),
        ("details", pa.string()),
    ])

    writer = pq.ParquetWriter(parquet_path, schema, compression="snappy")
    batch = []
    found = set()
    count = 0

    try:
        with raw_path.open("w", encoding="utf-8") as raw_file:
            for line in stream_lines(session, META_URL, "商品元数据"):
                obj = parse_json_line(line)
                if not isinstance(obj, dict):
                    continue

                parent = obj.get("parent_asin")
                if not parent or str(parent) not in selected:
                    continue

                parent = str(parent)
                if parent in found:
                    continue
                found.add(parent)

                row = {
                    "parent_asin": parent,
                    "main_category": obj.get("main_category"),
                    "title": obj.get("title"),
                    "average_rating": as_float(obj.get("average_rating")),
                    "rating_number": as_int(obj.get("rating_number"), None),
                    "features": json.dumps(obj.get("features"), ensure_ascii=False) if obj.get("features") is not None else None,
                    "description": json.dumps(obj.get("description"), ensure_ascii=False) if obj.get("description") is not None else None,
                    "price": str(obj.get("price")) if obj.get("price") is not None else None,
                    "store": json.dumps(obj.get("store"), ensure_ascii=False) if obj.get("store") is not None else None,
                    "categories": json.dumps(obj.get("categories"), ensure_ascii=False) if obj.get("categories") is not None else None,
                    "details": json.dumps(obj.get("details"), ensure_ascii=False) if obj.get("details") is not None else None,
                }

                raw_file.write(json.dumps(row, ensure_ascii=False) + "\n")
                batch.append(row)
                count += 1

                if len(batch) >= BATCH_SIZE:
                    write_parquet_batch(writer, batch, schema)
                    batch.clear()

                if count % 10_000 == 0:
                    log(f"已匹配商品元数据：{count:,}")

        if batch:
            write_parquet_batch(writer, batch, schema)

    finally:
        writer.close()

    missing = len(selected) - len(found)
    log(f"元数据匹配完成：匹配 {count:,} 个，未匹配 {missing:,} 个。")
    return count, missing


# ======================== 导出 CSV 特征表 ========================

def export_csv(conn, query, output_path, headers, transform=None):
    with output_path.open("w", newline="", encoding="utf-8-sig") as f:
        writer = csv.writer(f)
        writer.writerow(headers)
        cursor = conn.execute(query)
        while True:
            rows = cursor.fetchmany(10_000)
            if not rows:
                break
            for row in rows:
                writer.writerow(transform(row) if transform else row)


def export_feature_tables(conn):
    log("导出用户、商品、每日趋势和关系特征表。")

    export_csv(
        conn,
        """
        SELECT user_id, review_count,
               rating_sum / review_count,
               MAX(0, rating_sq_sum / review_count -
                   (rating_sum / review_count) * (rating_sum / review_count)),
               low_rating_count, high_rating_count,
               first_timestamp, last_timestamp
        FROM user_agg ORDER BY review_count DESC
        """,
        PROCESSED_DIR / "user_features.csv",
        [
            "user_id", "review_count", "avg_rating", "rating_variance",
            "low_rating_count", "high_rating_count",
            "first_timestamp", "last_timestamp"
        ],
        lambda r: [
            r[0], r[1], round(r[2], 4), round(r[3], 4),
            r[4], r[5], r[6], r[7]
        ]
    )

    export_csv(
        conn,
        """
        SELECT parent_asin, review_count,
               rating_sum / review_count,
               MAX(0, rating_sq_sum / review_count -
                   (rating_sum / review_count) * (rating_sum / review_count)),
               low_rating_count,
               low_rating_count * 1.0 / review_count,
               high_rating_count,
               high_rating_count * 1.0 / review_count,
               verified_count,
               CASE WHEN verified_known_count > 0
                    THEN verified_count * 1.0 / verified_known_count
                    ELSE NULL END,
               first_timestamp, last_timestamp
        FROM product_agg ORDER BY review_count DESC
        """,
        PROCESSED_DIR / "product_features.csv",
        [
            "parent_asin", "review_count", "avg_rating", "rating_variance",
            "low_rating_count", "low_rating_ratio",
            "high_rating_count", "high_rating_ratio",
            "verified_count", "verified_purchase_ratio",
            "first_timestamp", "last_timestamp"
        ],
        lambda r: [
            r[0], r[1], round(r[2], 4), round(r[3], 4),
            r[4], round(r[5], 4), r[6], round(r[7], 4),
            r[8], round(r[9], 4) if r[9] is not None else None,
            r[10], r[11]
        ]
    )

    export_csv(
        conn,
        """
        SELECT parent_asin, review_date, review_count,
               rating_sum / review_count,
               low_rating_count,
               low_rating_count * 1.0 / review_count,
               high_rating_count,
               high_rating_count * 1.0 / review_count
        FROM daily_agg ORDER BY parent_asin, review_date
        """,
        PROCESSED_DIR / "daily_product_features.csv",
        [
            "parent_asin", "review_date", "review_count", "avg_rating",
            "low_rating_count", "low_rating_ratio",
            "high_rating_count", "high_rating_ratio"
        ],
        lambda r: [
            r[0], r[1], r[2], round(r[3], 4),
            r[4], round(r[5], 4), r[6], round(r[7], 4)
        ]
    )

    export_csv(
        conn,
        """
        SELECT user_id, parent_asin, review_count
        FROM user_product ORDER BY user_id, parent_asin
        """,
        PROCESSED_DIR / "user_product_edges.csv",
        ["user_id", "parent_asin", "review_count"]
    )


# ======================== 清单、校验和主程序 ========================

def write_manifest(conn, stats):
    selected_products = conn.execute(
        "SELECT COUNT(*) FROM selected_products"
    ).fetchone()[0]
    actual_reviews = conn.execute(
        "SELECT COALESCE(SUM(review_count), 0) FROM product_agg"
    ).fetchone()[0]
    user_count = conn.execute(
        "SELECT COUNT(*) FROM user_agg"
    ).fetchone()[0]
    product_count = conn.execute(
        "SELECT COUNT(*) FROM product_agg"
    ).fetchone()[0]
    daily_rows = conn.execute(
        "SELECT COUNT(*) FROM daily_agg"
    ).fetchone()[0]
    edge_rows = conn.execute(
        "SELECT COUNT(*) FROM user_product"
    ).fetchone()[0]

    manifest = {
        "dataset": "Amazon Reviews 2023 - Electronics",
        "sampling_method": "Select complete parent_asin product review groups using deterministic SHA1 ordering",
        "target_reviews": TARGET_REVIEWS,
        "max_reviews_per_product": MAX_REVIEWS_PER_PRODUCT,
        "actual_reviews": actual_reviews,
        "selected_products": selected_products,
        "users_in_selected_product_scope": user_count,
        "products_with_reviews": product_count,
        "daily_product_rows": daily_rows,
        "unique_user_product_edges": edge_rows,
        "metadata_matched": stats.get("metadata_matched"),
        "metadata_missing": stats.get("metadata_missing"),
        "limitations": [
            "No ground-truth fake-review labels are supplied.",
            "No ground-truth product defect/failure labels are supplied.",
            "User features describe only reviews on selected products, not complete Amazon-wide user histories.",
            "Whole-product sampling may produce an actual review count below the target.",
            "Daily trends describe selected products only."
        ],
        "created_at": datetime.now(timezone.utc).isoformat()
    }

    path = PROCESSED_DIR / "sampling_manifest.json"
    path.write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2),
        encoding="utf-8"
    )

    log("抽样清单已生成：" + str(path))
    log(f"最终评论数：{actual_reviews:,}")
    log(f"入选商品数：{selected_products:,}")
    log(f"涉及用户数：{user_count:,}")
    log(f"用户—商品唯一关系数：{edge_rows:,}")


def main():
    print("=" * 72)
    print("Amazon Electronics 约50万条评论采集与项目数据表生成")
    print("=" * 72)
    print("工作目录：", ROOT)
    print("目标评论数：", f"{TARGET_REVIEWS:,}")
    print("单商品评论上限：", f"{MAX_REVIEWS_PER_PRODUCT:,}")
    print("注意：程序会扫描评论文件两遍、元数据文件一遍。")
    print("建议使用稳定网络，并确保 D 盘有足够空间。")
    print()

    make_dirs()
    check_existing_outputs()

    conn = init_db()
    session = get_session()

    try:
        first_pass_count_products(session, conn)
        select_products(conn)

        actual_reviews, invalid_reviews = second_pass_extract(session, conn)

        metadata_matched, metadata_missing = extract_metadata(session, conn)

        export_feature_tables(conn)

        stats = {
            "actual_reviews": actual_reviews,
            "invalid_reviews": invalid_reviews,
            "metadata_matched": metadata_matched,
            "metadata_missing": metadata_missing
        }
        write_manifest(conn, stats)

        log("全部处理完成。")
        log("请优先检查 data/processed/sampling_manifest.json。")
        log("Parquet 文件可直接由 PySpark 读取。")

    except KeyboardInterrupt:
        log("用户中断了程序。当前输出可能不完整，请删除 data 文件夹后重新运行。")
        raise
    except Exception as exc:
        log(f"程序失败：{exc}")
        log("如果是网络中断，当前版本不会从中断字节位置续传；请删除 data 文件夹后重新运行。")
        raise
    finally:
        session.close()
        conn.close()


if __name__ == "__main__":
    main()
