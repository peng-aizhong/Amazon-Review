# -*- coding: utf-8 -*-
"""
从 Amazon Reviews 2023 Electronics 商品元数据中恢复已采集商品的图片 URL。
只扫描远程元数据，不下载图片文件，不修改现有商品数据。
"""

import json
import sys
import time
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import requests


BASE_URL = (
    "https://huggingface.co/datasets/"
    "McAuley-Lab/Amazon-Reviews-2023/resolve/main/"
)
META_URL = BASE_URL + "raw/meta_categories/meta_Electronics.jsonl"

PRODUCT_PARQUET = Path(
    r"D:\AmazonReviews\data\collect\processed_bak\product_metadata.parquet"
)
OUTPUT_DIR = Path(r"D:\AmazonReviews\data\collect\processed")
OUTPUT_PARQUET = OUTPUT_DIR / "product_images.parquet"
TEMP_PARQUET = OUTPUT_DIR / "product_images.tmp.parquet"
REPORT_JSON = OUTPUT_DIR / "product_images_recovery_report.json"

READ_SIZE = 1024 * 1024
PROGRESS_EVERY = 250 * 1024 * 1024


def make_schema():
    return pa.schema([
        ("parent_asin", pa.string()),
        ("image_index", pa.int32()),
        ("variant", pa.string()),
        ("thumb", pa.string()),
        ("large", pa.string()),
        ("hi_res", pa.string()),
        ("image_url", pa.string()),
        ("is_primary", pa.bool_()),
    ])


def main():
    if not PRODUCT_PARQUET.is_file():
        raise FileNotFoundError(f"找不到商品元数据文件：{PRODUCT_PARQUET}")

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    # 防止意外覆盖已有结果。
    if OUTPUT_PARQUET.exists():
        raise FileExistsError(
            f"目标文件已经存在，为防止覆盖，程序停止：{OUTPUT_PARQUET}"
        )
    if TEMP_PARQUET.exists():
        raise FileExistsError(
            f"临时文件已经存在，请先检查或移走：{TEMP_PARQUET}"
        )

    print("读取现有商品 ASIN ...", flush=True)
    product_table = pq.read_table(
        PRODUCT_PARQUET, columns=["parent_asin"]
    )
    selected_asins = {
        str(x).strip()
        for x in product_table.column("parent_asin").to_pylist()
        if x is not None and str(x).strip()
    }

    print(f"商品记录数：{product_table.num_rows:,}", flush=True)
    print(f"唯一有效 ASIN：{len(selected_asins):,}", flush=True)
    if not selected_asins:
        raise RuntimeError("没有读取到有效 parent_asin，停止恢复。")

    rows = []
    matched_products = set()
    products_without_images = 0
    malformed_lines = 0
    json_lines = 0
    total_bytes = 0
    next_progress = PROGRESS_EVERY
    started = time.time()
    buffer = b""

    print("开始流式扫描远程 Electronics 元数据。", flush=True)
    print("注意：不会把 5.25 GB 文件保存到本地，但网络仍需传输文件内容。", flush=True)

    headers = {
        "Accept-Encoding": "identity",
        "User-Agent": "AmazonReviews-ProductImage-Recovery/1.0",
    }

    with requests.get(
        META_URL,
        headers=headers,
        stream=True,
        timeout=(30, 180),
    ) as response:
        response.raise_for_status()
        content_length = response.headers.get("Content-Length")
        content_range = response.headers.get("Content-Range")
        print(f"HTTP 状态：{response.status_code}", flush=True)
        print(f"Content-Length：{content_length}", flush=True)
        if content_range:
            print(f"Content-Range：{content_range}", flush=True)

        while True:
            chunk = response.raw.read(READ_SIZE, decode_content=True)
            if not chunk:
                break

            total_bytes += len(chunk)
            buffer += chunk

            while b"\n" in buffer:
                raw_line, buffer = buffer.split(b"\n", 1)
                if not raw_line.strip():
                    continue

                json_lines += 1
                try:
                    item = json.loads(raw_line)
                except (json.JSONDecodeError, UnicodeDecodeError):
                    malformed_lines += 1
                    continue

                asin = item.get("parent_asin")
                if asin is None:
                    continue
                asin = str(asin).strip()

                if asin not in selected_asins or asin in matched_products:
                    continue

                matched_products.add(asin)
                images = item.get("images")
                if not isinstance(images, list) or not images:
                    products_without_images += 1
                    continue

                for index, image_info in enumerate(images):
                    if not isinstance(image_info, dict):
                        continue

                    thumb = image_info.get("thumb")
                    large = image_info.get("large")
                    hi_res = image_info.get("hi_res")
                    variant = image_info.get("variant")

                    # 保留全部原始 URL；image_url 是前端优先使用的 URL。
                    image_url = hi_res or large or thumb
                    if not image_url:
                        continue

                    rows.append({
                        "parent_asin": asin,
                        "image_index": index,
                        "variant": str(variant) if variant is not None else None,
                        "thumb": str(thumb) if thumb else None,
                        "large": str(large) if large else None,
                        "hi_res": str(hi_res) if hi_res else None,
                        "image_url": str(image_url),
                        "is_primary": str(variant).upper() == "MAIN"
                        if variant is not None else index == 0,
                    })

            if total_bytes >= next_progress:
                elapsed = max(time.time() - started, 0.001)
                speed = total_bytes / elapsed / (1024 * 1024)
                print(
                    f"已扫描 {total_bytes / (1024**3):.2f} GB；"
                    f"匹配商品 {len(matched_products):,}/"
                    f"{len(selected_asins):,}；"
                    f"图片记录 {len(rows):,}；"
                    f"平均速度 {speed:.2f} MB/s",
                    flush=True,
                )
                next_progress += PROGRESS_EVERY

        # 处理文件最后一行（通常没有换行符）。
        if buffer.strip():
            json_lines += 1
            try:
                item = json.loads(buffer)
                asin = item.get("parent_asin")
                asin = str(asin).strip() if asin is not None else ""
                if asin in selected_asins and asin not in matched_products:
                    matched_products.add(asin)
                    images = item.get("images")
                    if not isinstance(images, list) or not images:
                        products_without_images += 1
                    else:
                        for index, image_info in enumerate(images):
                            if not isinstance(image_info, dict):
                                continue
                            thumb = image_info.get("thumb")
                            large = image_info.get("large")
                            hi_res = image_info.get("hi_res")
                            variant = image_info.get("variant")
                            image_url = hi_res or large or thumb
                            if not image_url:
                                continue
                            rows.append({
                                "parent_asin": asin,
                                "image_index": index,
                                "variant": str(variant) if variant is not None else None,
                                "thumb": str(thumb) if thumb else None,
                                "large": str(large) if large else None,
                                "hi_res": str(hi_res) if hi_res else None,
                                "image_url": str(image_url),
                                "is_primary": str(variant).upper() == "MAIN"
                                if variant is not None else index == 0,
                            })
            except (json.JSONDecodeError, UnicodeDecodeError):
                malformed_lines += 1

    elapsed = time.time() - started
    unmatched = len(selected_asins - matched_products)

    print("\n远程扫描完成，开始写入 Parquet ...", flush=True)
    schema = make_schema()
    table = pa.Table.from_pylist(rows, schema=schema)
    pq.write_table(
        table,
        TEMP_PARQUET,
        compression="zstd",
        use_dictionary=True,
    )

    # 写入后重新读取验证，再原子替换为正式文件。
    check = pq.read_table(TEMP_PARQUET)
    if check.num_rows != len(rows):
        raise RuntimeError(
            f"Parquet 校验失败：内存记录 {len(rows)}，文件记录 {check.num_rows}"
        )

    TEMP_PARQUET.replace(OUTPUT_PARQUET)

    report = {
        "source_url": META_URL,
        "source_bytes_scanned": total_bytes,
        "json_lines": json_lines,
        "malformed_lines": malformed_lines,
        "selected_products": len(selected_asins),
        "matched_products": len(matched_products),
        "unmatched_products": unmatched,
        "matched_products_without_images": products_without_images,
        "image_rows": check.num_rows,
        "elapsed_seconds": round(elapsed, 2),
        "output_parquet": str(OUTPUT_PARQUET),
    }
    REPORT_JSON.write_text(
        json.dumps(report, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )

    print("\n恢复完成。", flush=True)
    print(f"匹配商品：{len(matched_products):,}", flush=True)
    print(f"未匹配商品：{unmatched:,}", flush=True)
    print(f"匹配但没有图片的商品：{products_without_images:,}", flush=True)
    print(f"图片记录：{check.num_rows:,}", flush=True)
    print(f"Parquet 文件：{OUTPUT_PARQUET}", flush=True)
    print(f"结果报告：{REPORT_JSON}", flush=True)
    print(f"扫描耗时：{elapsed / 60:.1f} 分钟", flush=True)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print(
            "\n用户中断。正式 Parquet 不会生成；再次运行会从头扫描远程文件。",
            file=sys.stderr,
            flush=True,
        )
        raise
    except Exception as exc:
        print(f"\n恢复失败：{type(exc).__name__}: {exc}", file=sys.stderr, flush=True)
        raise
