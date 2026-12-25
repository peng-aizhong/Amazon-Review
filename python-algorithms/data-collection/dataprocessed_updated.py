

from pathlib import Path
from collections import Counter
from html import unescape
import math
import re
import warnings

import numpy as np
import pandas as pd
import matplotlib.pyplot as plt
import matplotlib.dates as mdates

warnings.filterwarnings("ignore")

# ============================================================
# 一、路径和基础配置
# ============================================================

PROJECT_DIR = Path(r"D:\AmazonReviews")
DATA_DIR = PROJECT_DIR / "data" / "collect" / "processed"

REVIEW_FILE = DATA_DIR / "reviews_clean.parquet"

FEATURE_FILES = {
    "评论文本特征": DATA_DIR / "review_text_features.parquet",
    "商品元数据": DATA_DIR / "product_metadata.parquet",
    "商品特征": DATA_DIR / "product_features.csv",
    "用户特征": DATA_DIR / "user_features.csv",
    "每日商品特征": DATA_DIR / "daily_product_features.csv",
    "用户商品关系": DATA_DIR / "user_product_edges.parquet",
}

# 时间戳审计范围：仅用于识别明显异常的毫秒时间戳
# 不代表 Amazon 数据集官方规定的时间范围
MIN_VALID_DATE = pd.Timestamp("1990-01-01", tz="UTC")
MAX_VALID_DATE = pd.Timestamp("2100-01-01", tz="UTC")

# CSV 分块读取大小
CSV_CHUNK_SIZE = 100_000

# 中文字体
plt.rcParams["font.sans-serif"] = [
    "Microsoft YaHei",
    "SimHei",
    "Arial Unicode MS"
]
plt.rcParams["axes.unicode_minus"] = False

# ============================================================
# 二、辅助函数
# ============================================================

def print_title(title):
    print("\n" + "=" * 80)
    print(title)
    print("=" * 80)


def print_dataframe(df, max_rows=10):
    if df is None or df.empty:
        print("无数据可展示")
        return

    with pd.option_context(
        "display.max_columns", None,
        "display.width", 220,
        "display.max_colwidth", 45
    ):
        print(df.head(max_rows).to_string(index=False))


def normalize_text(value):
    """
    清理文本：
    1. HTML 实体解码
    2. 移除 HTML 标签
    3. 移除控制字符
    4. 合并连续空白
    """
    if pd.isna(value):
        return ""

    text = str(value)

    # HTML 实体解码
    text = unescape(text)

    # 删除 HTML 标签
    text = re.sub(r"<[^>]*>", " ", text)

    # 删除不可见控制字符，保留常规空格
    text = re.sub(r"[\x00-\x08\x0b-\x1f\x7f]", " ", text)

    # 合并连续空白
    text = re.sub(r"\s+", " ", text)

    return text.strip()


def normalize_nullable_boolean(series):
    """
    将 verified_purchase 规范化为 pandas nullable Boolean。
    不将无法识别的值直接当作 False。
    """
    true_values = {
        "true", "1", "yes", "y", "是"
    }
    false_values = {
        "false", "0", "no", "n", "否"
    }

    def convert(value):
        if pd.isna(value):
            return pd.NA

        if isinstance(value, (bool, np.bool_)):
            return bool(value)

        text = str(value).strip().lower()

        if text in true_values:
            return True

        if text in false_values:
            return False

        return pd.NA

    return series.map(convert).astype("boolean")


def parse_timestamp(series):
    """
    将毫秒时间戳转换为 UTC 时间。
    超出设定审计范围的值视为异常。
    """
    numeric = pd.to_numeric(series, errors="coerce")

    # 转为毫秒时间戳
    dates = pd.to_datetime(
        numeric,
        unit="ms",
        errors="coerce",
        utc=True
    )

    valid = (
        dates.notna()
        & (dates >= MIN_VALID_DATE)
        & (dates <= MAX_VALID_DATE)
    )

    dates = dates.where(valid, pd.NaT)

    return numeric, dates


def count_csv_rows(path):
    """
    分块统计 CSV 全量数据行数。
    不将 CSV 表头计入数据行数。
    """
    total = 0

    for chunk in pd.read_csv(
        path,
        chunksize=CSV_CHUNK_SIZE,
        low_memory=False
    ):
        total += len(chunk)

    return total


def read_feature_preview(path, suffix, preview_rows=5):
    if suffix == ".parquet":
        df = pd.read_parquet(path)
        total_rows = len(df)
        preview = df.head(preview_rows)
        columns = list(df.columns)

    elif suffix == ".csv":
        # 全量分块统计行数
        total_rows = count_csv_rows(path)

        # 只读取少量数据用于展示
        preview = pd.read_csv(
            path,
            nrows=preview_rows,
            low_memory=False
        )
        columns = list(preview.columns)

    else:
        return None

    return {
        "rows": total_rows,
        "columns": columns,
        "preview": preview
    }


def missing_count(series):
    """统计真正的空值以及纯空白字符串。"""
    result = series.isna()

    if (
        pd.api.types.is_object_dtype(series)
        or pd.api.types.is_string_dtype(series)
    ):
        result = result | series.astype("string").str.strip().eq("").fillna(False)

    return int(result.sum())


def show_section(title, data):
    print_title(title)
    print_dataframe(data, max_rows=30)


# ============================================================
# 三、检查文件
# ============================================================

print_title("数据文件检查")

if not REVIEW_FILE.exists():
    raise FileNotFoundError(
        f"未找到评论数据文件：{REVIEW_FILE}"
    )

print(f"评论数据文件：{REVIEW_FILE}")
print(f"文件大小：{REVIEW_FILE.stat().st_size / 1024 / 1024:.2f} MB")

# ============================================================
# 四、读取评论数据
# ============================================================

print_title("读取评论数据")

df_original = pd.read_parquet(REVIEW_FILE)

if df_original.empty:
    raise ValueError("评论数据为空，无法开展实验。")

print(f"评论总数：{len(df_original):,}")
print(f"字段数量：{len(df_original.columns)}")
print(f"字段列表：{list(df_original.columns)}")

required_columns = [
    "rating",
    "title",
    "text",
    "asin",
    "parent_asin",
    "user_id",
    "timestamp",
    "review_date",
    "helpful_vote",
    "verified_purchase",
]

missing_columns = [
    col for col in required_columns
    if col not in df_original.columns
]

if missing_columns:
    raise ValueError(
        f"评论数据缺少必要字段：{missing_columns}"
    )

print("\n当前已保存评论数据样例：")
print_dataframe(df_original, 10)

# ============================================================
# 五、处理前数据质量审计
# ============================================================

print_title("处理前数据质量审计")

before_rows = len(df_original)

# 1. 各字段缺失数量
missing_before = {}

for col in df_original.columns:
    missing_before[col] = missing_count(df_original[col])

missing_before_df = pd.DataFrame({
    "字段": list(missing_before.keys()),
    "缺失数量": list(missing_before.values()),
})

missing_before_df["缺失比例(%)"] = (
    missing_before_df["缺失数量"] / before_rows * 100
).round(4)

missing_before_df = missing_before_df.sort_values(
    "缺失数量",
    ascending=False
)

show_section("各字段缺失情况（处理前）", missing_before_df)

# 2. 完整重复记录
duplicate_before = int(
    df_original.duplicated(keep="first").sum()
)

# 3. 评分异常
rating_numeric_before = pd.to_numeric(
    df_original["rating"],
    errors="coerce"
)

rating_missing_before = int(
    rating_numeric_before.isna().sum()
)

rating_invalid_before = int(
    (
        rating_numeric_before.notna()
        & ~rating_numeric_before.between(1, 5)
    ).sum()
)

# 4. 时间戳异常
timestamp_numeric_before, timestamp_dates_before = parse_timestamp(
    df_original["timestamp"]
)

timestamp_missing_before = int(
    timestamp_numeric_before.isna().sum()
)

timestamp_invalid_before = int(
    (
        timestamp_numeric_before.notna()
        & timestamp_dates_before.isna()
    ).sum()
)

# 5. 空标题和空正文
title_empty_before = missing_count(df_original["title"])
text_empty_before = missing_count(df_original["text"])

# 6. ID 缺失
id_missing_before = {
    col: missing_count(df_original[col])
    for col in ["asin", "parent_asin", "user_id"]
}

quality_before = pd.DataFrame([
    ["评论总数", before_rows],
    ["完整重复记录", duplicate_before],
    ["评分缺失或无法转换", rating_missing_before],
    ["评分不在 1~5 范围", rating_invalid_before],
    ["时间戳缺失或无法转换", timestamp_missing_before],
    ["时间戳超出审计范围", timestamp_invalid_before],
    ["空标题", title_empty_before],
    ["空正文", text_empty_before],
    ["ASIN 缺失", id_missing_before["asin"]],
    ["Parent ASIN 缺失", id_missing_before["parent_asin"]],
    ["用户 ID 缺失", id_missing_before["user_id"]],
], columns=["质量指标", "数量"])

show_section("处理前质量问题汇总", quality_before)

# ============================================================
# 六、原始重复记录检查
# ============================================================

print_title("原始完整重复记录检查")

print(f"完整重复记录数：{duplicate_before:,}")
print(
    f"完整重复记录比例："
    f"{duplicate_before / before_rows * 100:.4f}%"
)

# ============================================================
# 七、执行数据清洗
# ============================================================

print_title("开始数据清洗")

# 深拷贝，保证原始数据不被修改
df = df_original.copy(deep=True)

# ------------------------------------------------------------
# 1. 记录各字段处理前的缺失标记
# ------------------------------------------------------------

for col in required_columns:
    if col in ["title", "text"]:
        df[col + "_missing"] = (
            df[col].isna()
            | df[col].astype("string").str.strip().eq("").fillna(False)
        )
    else:
        df[col + "_missing"] = df[col].isna()

# ------------------------------------------------------------
# 2. rating：转换数值，非法评分标记缺失
# ------------------------------------------------------------

df["rating"] = pd.to_numeric(
    df["rating"],
    errors="coerce"
)

invalid_rating_mask = (
    df["rating"].notna()
    & ~df["rating"].between(1, 5)
)

invalid_rating_count = int(invalid_rating_mask.sum())

df.loc[invalid_rating_mask, "rating"] = np.nan

# 不使用均值、中位数或众数填充评分。
# 评分是监督学习中的重要标签，伪造评分会污染标签。

# ------------------------------------------------------------
# 3. title：清洗文本，缺失填空字符串
# ------------------------------------------------------------

df["title"] = df["title"].map(normalize_text)

# ------------------------------------------------------------
# 4. text：清洗正文，缺失填空字符串
# ------------------------------------------------------------

df["text"] = df["text"].map(normalize_text)

# ------------------------------------------------------------
# 5. asin、parent_asin、user_id：规范化字符串
# ------------------------------------------------------------

for col in ["asin", "parent_asin", "user_id"]:
    df[col] = df[col].astype("string").str.strip()

    df[col] = df[col].replace({
        "": pd.NA,
        "nan": pd.NA,
        "None": pd.NA,
        "null": pd.NA,
    })

# 不根据其他评论猜测缺失的用户 ID 或商品 ID。
# 缺失 ID 的评论仍保留，但不能参与相应的关系关联分析。

# ------------------------------------------------------------
# 6. timestamp：转换和异常值处理
# ------------------------------------------------------------

timestamp_numeric, timestamp_dates = parse_timestamp(
    df["timestamp"]
)

df["timestamp"] = timestamp_numeric

invalid_timestamp_mask = (
    timestamp_numeric.notna()
    & timestamp_dates.isna()
)

invalid_timestamp_count = int(
    invalid_timestamp_mask.sum()
)

df.loc[invalid_timestamp_mask, "timestamp"] = np.nan

# ------------------------------------------------------------
# 7. review_date：根据有效 timestamp 恢复日期
# ------------------------------------------------------------

existing_review_date = pd.to_datetime(
    df["review_date"],
    errors="coerce",
    utc=True
)

# timestamp 有效时，以 timestamp 推导的日期为准
valid_timestamp_dates = pd.to_datetime(
    df["timestamp"],
    unit="ms",
    errors="coerce",
    utc=True
)

derived_review_date = valid_timestamp_dates.dt.strftime("%Y-%m-%d")

# 原 review_date 无效时，使用有效 timestamp 推导的日期
existing_date_string = existing_review_date.dt.strftime("%Y-%m-%d")

df["review_date"] = existing_date_string

recover_mask = (
    df["review_date"].isna()
    & derived_review_date.notna()
)

df.loc[recover_mask, "review_date"] = (
    derived_review_date.loc[recover_mask]
)

# 如果 timestamp 缺失但 review_date 有效，则保留日期。
# 不能根据日期反推精确到毫秒的 timestamp。

# ------------------------------------------------------------
# 8. helpful_vote：转换为非负整数，缺失填 0
# ------------------------------------------------------------

helpful_numeric = pd.to_numeric(
    df["helpful_vote"],
    errors="coerce"
)

invalid_helpful_mask = (
    helpful_numeric.notna()
    & (
        (helpful_numeric < 0)
        | (helpful_numeric % 1 != 0)
    )
)

helpful_numeric.loc[invalid_helpful_mask] = np.nan

helpful_missing_current = int(
    helpful_numeric.isna().sum()
)

df["helpful_vote"] = (
    helpful_numeric.fillna(0)
    .astype("int64")
)

# 注意：
# 之前的采集程序可能已经把原始无效 helpful_vote 转成 0。
# 因此当前 Parquet 中的 0 不一定都代表原始真实的 0，
# 也无法从当前文件反推此前已经被转换掉的原始缺失数量。

# ------------------------------------------------------------
# 9. verified_purchase：nullable Boolean
# ------------------------------------------------------------

df["verified_purchase"] = normalize_nullable_boolean(
    df["verified_purchase"]
)

# 不将无法识别的值直接填成 False。

# ------------------------------------------------------------
# 10. 规范化后重复记录检查
# ------------------------------------------------------------

# 只对原始评论字段进行重复判断，不包含新生成的标记列
dedup_columns = required_columns

normalized_duplicate_before = int(
    df.duplicated(subset=dedup_columns, keep="first").sum()
)

# 去除规范化后完全重复的评论
rows_before_dedup = len(df)

df = df.drop_duplicates(
    subset=dedup_columns,
    keep="first"
).reset_index(drop=True)

rows_after_dedup = len(df)

removed_duplicates = (
    rows_before_dedup - rows_after_dedup
)


# ============================================================
# 七-A、将本次清洗结果覆盖写回本地数据，并重建派生特征
# ============================================================

import shutil
from datetime import datetime

# 只更新由评论数据直接派生的文件；商品元数据是独立采集结果，不在此处改写。
REBUILD_OUTPUTS = {
    "评论主表": REVIEW_FILE,
    "评论文本特征": FEATURE_FILES["评论文本特征"],
    "商品特征": FEATURE_FILES["商品特征"],
    "用户特征": FEATURE_FILES["用户特征"],
    "每日商品特征": FEATURE_FILES["每日商品特征"],
    "用户商品事件边": FEATURE_FILES["用户商品关系"],
    "用户商品聚合关系": DATA_DIR / "user_product_edges.csv",
}

BACKUP_ROOT = DATA_DIR / "_backup"
RUN_BACKUP_DIR = BACKUP_ROOT / datetime.now().strftime("%Y%m%d_%H%M%S")


def atomic_write_parquet(frame, target):
    target.parent.mkdir(parents=True, exist_ok=True)
    temp = target.with_name(target.stem + ".__new__" + target.suffix)
    frame.to_parquet(temp, index=False, engine="pyarrow", compression="snappy")
    # 写完后再替换，避免中途失败留下半个正式文件。
    temp.replace(target)


def atomic_write_csv(frame, target):
    target.parent.mkdir(parents=True, exist_ok=True)
    temp = target.with_name(target.stem + ".__new__" + target.suffix)
    frame.to_csv(temp, index=False, encoding="utf-8-sig")
    temp.replace(target)


def safe_ratio(numerator, denominator):
    return numerator / denominator if denominator else 0.0


def rebuild_derived_outputs(clean_df):
    print_title("覆盖更新本地数据文件与派生特征")

    # 先验证输入数据，再备份将被覆盖的旧文件。
    if clean_df.empty:
        raise ValueError("清洗后的评论数据为空，拒绝覆盖现有数据。")

    required = [
        "rating", "title", "text", "asin", "parent_asin", "user_id",
        "timestamp", "review_date", "helpful_vote", "verified_purchase"
    ]
    absent = [c for c in required if c not in clean_df.columns]
    if absent:
        raise ValueError(f"清洗结果缺少重建特征所需字段：{absent}")

    existing_targets = [p for p in REBUILD_OUTPUTS.values() if p.exists()]
    if existing_targets:
        RUN_BACKUP_DIR.mkdir(parents=True, exist_ok=True)
        for old_file in existing_targets:
            backup_file = RUN_BACKUP_DIR / old_file.name
            shutil.copy2(old_file, backup_file)
            print(f"[已备份] {old_file} -> {backup_file}")
        print(f"旧文件备份目录：{RUN_BACKUP_DIR}")
    else:
        print("未发现旧输出文件，本次将直接创建。")

    # 输出评论主表时只保留原始 10 个业务字段，避免把审计辅助标记列写入 Hive 主表。
    reviews_out = clean_df[required].copy()
    reviews_out["rating"] = pd.to_numeric(reviews_out["rating"], errors="coerce").astype("float64")
    reviews_out["timestamp"] = pd.to_numeric(reviews_out["timestamp"], errors="coerce").astype("Int64")
    reviews_out["helpful_vote"] = pd.to_numeric(
        reviews_out["helpful_vote"], errors="coerce"
    ).fillna(0).astype("int64")
    reviews_out["verified_purchase"] = normalize_nullable_boolean(
        reviews_out["verified_purchase"]
    )
    for col in ["title", "text", "asin", "parent_asin", "user_id", "review_date"]:
        reviews_out[col] = reviews_out[col].astype("string")

    # 与采集程序保持一致：文本特征基于清洗后的 title/text 计算。
    text = reviews_out["text"].fillna("").astype(str)
    title = reviews_out["title"].fillna("").astype(str)
    uppercase_ratio = []
    for value in text:
        letters = [ch for ch in value if ch.isalpha()]
        uppercase_ratio.append(
            sum(ch.isupper() for ch in letters) / len(letters) if letters else 0.0
        )

    text_features = pd.DataFrame({
        "parent_asin": reviews_out["parent_asin"],
        "user_id": reviews_out["user_id"],
        "timestamp": reviews_out["timestamp"],
        "text_length": text.map(len).astype("int32"),
        "title_length": title.map(len).astype("int32"),
        "exclamation_count": text.map(lambda x: x.count("!")).astype("int32"),
        "question_count": text.map(lambda x: x.count("?")).astype("int32"),
        "uppercase_ratio": np.asarray(uppercase_ratio, dtype="float64"),
        "text_sha1": text.map(
            lambda x: __import__("hashlib").sha1(
                x.strip().lower().encode("utf-8")
            ).hexdigest() if x.strip() else None
        ),
    })

    # 评论事件边：一条评论对应一条事件记录，不做 user-product 去重。
    event_edges = pd.DataFrame({
        "user_id": reviews_out["user_id"],
        "parent_asin": reviews_out["parent_asin"],
        "asin": reviews_out["asin"],
        "timestamp": reviews_out["timestamp"],
        "rating": reviews_out["rating"],
        "verified_purchase": reviews_out["verified_purchase"],
        "helpful_vote": reviews_out["helpful_vote"],
    })

    # 聚合统计仅纳入具有有效评分的记录；用户统计还要求 user_id 非空，
    # 与原始 collect_electronics_500k.py 的聚合口径保持一致。
    valid_rating = reviews_out["rating"].notna()
    rated = reviews_out.loc[valid_rating].copy()
    rated["rating"] = pd.to_numeric(rated["rating"], errors="coerce")
    rated["low_flag"] = (rated["rating"] <= 2).astype("int64")
    rated["high_flag"] = (rated["rating"] >= 4).astype("int64")

    user_source = rated.loc[rated["user_id"].notna()].copy()
    if not user_source.empty:
        user_features = user_source.groupby("user_id", dropna=True).agg(
            review_count=("rating", "size"),
            avg_rating=("rating", "mean"),
            rating_variance=("rating", "var"),
            low_rating_count=("low_flag", "sum"),
            high_rating_count=("high_flag", "sum"),
            first_timestamp=("timestamp", "min"),
            last_timestamp=("timestamp", "max"),
        ).reset_index()
        # 原采集程序使用总体方差 E[x²]-E[x]²，而不是 pandas 默认样本方差。
        user_features["rating_variance"] = user_source.groupby("user_id")["rating"].var(ddof=0).values
        user_features["avg_rating"] = user_features["avg_rating"].round(4)
        user_features["rating_variance"] = user_features["rating_variance"].fillna(0).round(4)
        user_features = user_features.sort_values("review_count", ascending=False)
    else:
        user_features = pd.DataFrame(columns=[
            "user_id", "review_count", "avg_rating", "rating_variance",
            "low_rating_count", "high_rating_count", "first_timestamp", "last_timestamp"
        ])

    product_source = rated.copy()
    if not product_source.empty:
        product_source["verified_known"] = product_source["verified_purchase"].notna().astype("int64")
        product_source["verified_true"] = (
            product_source["verified_purchase"].eq(True).fillna(False).astype("int64")
        )
        product_features = product_source.groupby("parent_asin", dropna=True).agg(
            review_count=("rating", "size"),
            avg_rating=("rating", "mean"),
            rating_variance=("rating", lambda x: x.var(ddof=0)),
            low_rating_count=("low_flag", "sum"),
            high_rating_count=("high_flag", "sum"),
            verified_count=("verified_true", "sum"),
            verified_known_count=("verified_known", "sum"),
            first_timestamp=("timestamp", "min"),
            last_timestamp=("timestamp", "max"),
        ).reset_index()
        product_features["low_rating_ratio"] = (
            product_features["low_rating_count"] / product_features["review_count"]
        )
        product_features["high_rating_ratio"] = (
            product_features["high_rating_count"] / product_features["review_count"]
        )
        product_features["verified_purchase_ratio"] = np.where(
            product_features["verified_known_count"] > 0,
            product_features["verified_count"] / product_features["verified_known_count"],
            np.nan
        )
        product_features[["avg_rating", "rating_variance", "low_rating_ratio",
                          "high_rating_ratio", "verified_purchase_ratio"]] = (
            product_features[["avg_rating", "rating_variance", "low_rating_ratio",
                              "high_rating_ratio", "verified_purchase_ratio"]].round(4)
        )
        product_features = product_features.drop(columns=["verified_known_count"])
        product_features = product_features.sort_values("review_count", ascending=False)
    else:
        product_features = pd.DataFrame(columns=[
            "parent_asin", "review_count", "avg_rating", "rating_variance",
            "low_rating_count", "low_rating_ratio", "high_rating_count",
            "high_rating_ratio", "verified_count", "verified_purchase_ratio",
            "first_timestamp", "last_timestamp"
        ])

    daily_source = rated.loc[rated["review_date"].notna()].copy()
    if not daily_source.empty:
        daily_features = daily_source.groupby(
            ["parent_asin", "review_date"], dropna=True
        ).agg(
            review_count=("rating", "size"),
            avg_rating=("rating", "mean"),
            low_rating_count=("low_flag", "sum"),
            high_rating_count=("high_flag", "sum"),
        ).reset_index()
        daily_features["low_rating_ratio"] = (
            daily_features["low_rating_count"] / daily_features["review_count"]
        )
        daily_features["high_rating_ratio"] = (
            daily_features["high_rating_count"] / daily_features["review_count"]
        )
        for col in ["avg_rating", "low_rating_ratio", "high_rating_ratio"]:
            daily_features[col] = daily_features[col].round(4)
        daily_features = daily_features.sort_values(["parent_asin", "review_date"])
    else:
        daily_features = pd.DataFrame(columns=[
            "parent_asin", "review_date", "review_count", "avg_rating",
            "low_rating_count", "low_rating_ratio", "high_rating_count", "high_rating_ratio"
        ])

    # 聚合关系 CSV：每个 user_id + parent_asin 一行，计数为交互次数。
    relation_source = rated.loc[
        rated["user_id"].notna() & rated["parent_asin"].notna()
    ]
    if not relation_source.empty:
        user_product_agg = relation_source.groupby(
            ["user_id", "parent_asin"], dropna=True
        ).size().reset_index(name="review_count")
        user_product_agg = user_product_agg.sort_values(["user_id", "parent_asin"])
    else:
        user_product_agg = pd.DataFrame(columns=["user_id", "parent_asin", "review_count"])

    # 先写临时文件，再逐个替换正式文件。商品元数据不重算、不覆盖。
    atomic_write_parquet(reviews_out, REVIEW_FILE)
    atomic_write_parquet(text_features, FEATURE_FILES["评论文本特征"])
    atomic_write_csv(product_features, FEATURE_FILES["商品特征"])
    atomic_write_csv(user_features, FEATURE_FILES["用户特征"])
    atomic_write_csv(daily_features, FEATURE_FILES["每日商品特征"])
    atomic_write_parquet(event_edges, FEATURE_FILES["用户商品关系"])
    atomic_write_csv(user_product_agg, DATA_DIR / "user_product_edges.csv")

    # 写入后立即做行数与关键字段校验，任何不一致都明确报错。
    checks = {
        "reviews_clean.parquet": (len(pd.read_parquet(REVIEW_FILE)), len(reviews_out)),
        "review_text_features.parquet": (len(pd.read_parquet(FEATURE_FILES["评论文本特征"])), len(reviews_out)),
        "user_product_edges.parquet（评论事件边）": (len(pd.read_parquet(FEATURE_FILES["用户商品关系"])), len(reviews_out)),
        "product_features.csv": (len(pd.read_csv(FEATURE_FILES["商品特征"])), len(product_features)),
        "user_features.csv": (len(pd.read_csv(FEATURE_FILES["用户特征"])), len(user_features)),
        "daily_product_features.csv": (len(pd.read_csv(FEATURE_FILES["每日商品特征"])), len(daily_features)),
        "user_product_edges.csv（聚合关系）": (len(pd.read_csv(DATA_DIR / "user_product_edges.csv")), len(user_product_agg)),
    }
    for name, (actual, expected) in checks.items():
        print(f"{name}: 写入 {actual:,} 行；预期 {expected:,} 行")
        if actual != expected:
            raise RuntimeError(f"{name} 写入行数校验失败：{actual} != {expected}")

    print("\n本次本地数据更新完成。")
    print("商品元数据 product_metadata.parquet 保持原样，未重复下载或覆盖。")
    print("注意：本段只更新本地 processed 文件；HDFS/Hive 的发布与分析结果重跑需要单独执行部署步骤。")


rebuild_derived_outputs(df)


# ============================================================
# 八、缺失值处理结果统计
# ============================================================

print_title("字段级缺失值处理结果")

missing_result = []

for col in required_columns:
    before_count = missing_count(df_original[col])
    after_count = missing_count(df[col])

    if col == "rating":
        rule = "非法评分转缺失；不填充真实评分"

    elif col == "title":
        rule = "缺失填空字符串，保留缺失标记"

    elif col == "text":
        rule = "缺失填空字符串，保留缺失标记"

    elif col in ["asin", "parent_asin", "user_id"]:
        rule = "无法可靠恢复，保留缺失"

    elif col == "timestamp":
        rule = "异常时间戳转缺失，不伪造精确时间"

    elif col == "review_date":
        rule = "优先由有效 timestamp 推导日期"

    elif col == "helpful_vote":
        rule = "无效值和缺失值填 0；历史归零无法追溯"

    elif col == "verified_purchase":
        rule = "转换为 nullable Boolean，未知值保留缺失"

    else:
        rule = "按字段类型处理"

    missing_result.append({
        "字段": col,
        "处理前缺失数": before_count,
        "处理后缺失数": after_count,
        "缺失数量变化": before_count - after_count,
        "处理规则": rule,
    })

missing_result_df = pd.DataFrame(missing_result)

show_section(
    "各字段缺失值处理前后对比",
    missing_result_df
)

print("\n本次处理中的具体操作：")
print(f"评分非法值转缺失：{invalid_rating_count:,}")
print(f"时间戳异常值转缺失：{invalid_timestamp_count:,}")
print(f"日期恢复数量：{int(recover_mask.sum()):,}")
print(f"helpful_vote 本次可识别的缺失/无效值：{helpful_missing_current:,}")
print(f"规范化后重复记录：{normalized_duplicate_before:,}")
print(f"实际去重删除记录：{removed_duplicates:,}")

# ============================================================
# 九、处理后数据质量统计
# ============================================================

print_title("处理后数据质量统计")

after_rows = len(df)

missing_after = {
    col: missing_count(df[col])
    for col in required_columns
}

duplicate_after = int(
    df.duplicated(subset=dedup_columns, keep="first").sum()
)

rating_after = pd.to_numeric(
    df["rating"],
    errors="coerce"
)

rating_invalid_after = int(
    (
        rating_after.notna()
        & ~rating_after.between(1, 5)
    ).sum()
)

timestamp_after_numeric, timestamp_after_dates = parse_timestamp(
    df["timestamp"]
)

timestamp_invalid_after = int(
    (
        timestamp_after_numeric.notna()
        & timestamp_after_dates.isna()
    ).sum()
)

quality_after = pd.DataFrame([
    ["评论总数", after_rows],
    ["完整重复记录", duplicate_after],
    ["评分缺失", missing_after["rating"]],
    ["评分不在 1~5 范围", rating_invalid_after],
    ["时间戳缺失", missing_after["timestamp"]],
    ["时间戳超出审计范围", timestamp_invalid_after],
    ["空标题", missing_after["title"]],
    ["空正文", missing_after["text"]],
    ["ASIN 缺失", missing_after["asin"]],
    ["Parent ASIN 缺失", missing_after["parent_asin"]],
    ["用户 ID 缺失", missing_after["user_id"]],
], columns=["质量指标", "数量"])

show_section("处理后质量问题汇总", quality_after)

print("\n数据处理总体情况：")
print(f"处理前评论数：{before_rows:,}")
print(f"处理后评论数：{after_rows:,}")
print(f"去重删除评论数：{removed_duplicates:,}")
print(
    f"评论数量变化比例："
    f"{(before_rows - after_rows) / before_rows * 100:.4f}%"
)

# ============================================================
# 十、字段类型检查
# ============================================================

print_title("处理后字段类型")

dtype_df = pd.DataFrame({
    "字段": df.columns,
    "数据类型": [
        str(df[col].dtype)
        for col in df.columns
    ],
})

print_dataframe(dtype_df, 30)

# ============================================================
# 十一、处理后数据样例
# ============================================================

print_title("处理后评论数据样例")

sample_columns = [
    "rating",
    "title",
    "text",
    "asin",
    "parent_asin",
    "user_id",
    "timestamp",
    "review_date",
    "helpful_vote",
    "verified_purchase",
]

print_dataframe(df[sample_columns], 10)

# ============================================================
# 十二、检查已有特征文件
# ============================================================

print_title("已有特征文件检查")

feature_results = []
feature_previews = {}

for name, path in FEATURE_FILES.items():

    if not path.exists():
        print(f"\n[未找到] {name}: {path}")
        feature_results.append({
            "数据文件": name,
            "状态": "不存在",
            "记录数": None,
            "字段数": None,
            "文件大小(MB)": None,
        })
        continue

    suffix = path.suffix.lower()

    try:
        result = read_feature_preview(
            path,
            suffix,
            preview_rows=5
        )

        if result is None:
            continue

        feature_previews[name] = result["preview"]

        feature_results.append({
            "数据文件": name,
            "状态": "读取成功",
            "记录数": result["rows"],
            "字段数": len(result["columns"]),
            "文件大小(MB)": round(
                path.stat().st_size / 1024 / 1024,
                2
            ),
        })

        print(f"\n{name}")
        print(f"路径：{path}")
        print(f"全量记录数：{result['rows']:,}")
        print(f"字段数量：{len(result['columns'])}")
        print(f"字段：{result['columns']}")
        print("数据样例：")
        print_dataframe(result["preview"], 5)

    except Exception as e:
        print(f"\n[读取失败] {name}: {e}")

        feature_results.append({
            "数据文件": name,
            "状态": f"读取失败：{e}",
            "记录数": None,
            "字段数": None,
            "文件大小(MB)": round(
                path.stat().st_size / 1024 / 1024,
                2
            ),
        })

feature_summary_df = pd.DataFrame(feature_results)

show_section(
    "已有特征文件统计汇总",
    feature_summary_df
)

# ============================================================
# 十三、月度评论数量统计
# ============================================================

print_title("月度评论数量统计")

# 使用清洗后的 review_date
monthly_source = pd.to_datetime(
    df["review_date"],
    errors="coerce"
)

monthly_data = (
    monthly_source
    .dropna()
    .dt.to_period("M")
    .value_counts()
    .sort_index()
)

if len(monthly_data) > 0:

    monthly_df = monthly_data.rename(
        "评论数量"
    ).reset_index()

    monthly_df.columns = [
        "月份",
        "评论数量"
    ]

    print(f"有效月份数量：{len(monthly_df)}")
    print(f"最早月份：{monthly_df['月份'].min()}")
    print(f"最晚月份：{monthly_df['月份'].max()}")
    print(f"参与月度统计的评论数：{monthly_df['评论数量'].sum():,}")

    print("\n月度评论数量数据：")
    print_dataframe(monthly_df, 30)

else:
    monthly_df = pd.DataFrame(
        columns=["月份", "评论数量"]
    )
    print("没有有效日期，无法统计月度评论数量。")

# ============================================================
# 十四、生成图表
# ============================================================

print_title("生成数据分析图表")

# ------------------------------------------------------------
# 图表：各字段缺失值数量
# ------------------------------------------------------------

missing_plot = missing_before_df[
    missing_before_df["缺失数量"] > 0
].sort_values("缺失数量", ascending=True)

if not missing_plot.empty:
    plt.figure(figsize=(10, 6))

    plt.barh(
        missing_plot["字段"],
        missing_plot["缺失数量"]
    )

    plt.xlabel("缺失记录数")
    plt.ylabel("数据字段")
    plt.title("各字段缺失值分布")
    plt.tight_layout()
    plt.show()

# ------------------------------------------------------------
# 图表：数据质量问题对比
# ------------------------------------------------------------

quality_compare = pd.DataFrame({
    "质量指标": [
        "完整重复记录",
        "评分缺失或无法转换",
        "评分非法值",
        "时间戳缺失或无法转换",
        "时间戳异常",
        "空标题",
        "空正文",
    ],
    "处理前": [
        duplicate_before,
        rating_missing_before,
        rating_invalid_before,
        timestamp_missing_before,
        timestamp_invalid_before,
        title_empty_before,
        text_empty_before,
    ],
    "处理后": [
        duplicate_after,
        missing_after["rating"],
        rating_invalid_after,
        missing_after["timestamp"],
        timestamp_invalid_after,
        missing_after["title"],
        missing_after["text"],
    ],
})

x = np.arange(len(quality_compare))
width = 0.36

plt.figure(figsize=(12, 6))

plt.bar(
    x - width / 2,
    quality_compare["处理前"],
    width,
    label="处理前"
)

plt.bar(
    x + width / 2,
    quality_compare["处理后"],
    width,
    label="处理后"
)

plt.xticks(
    x,
    quality_compare["质量指标"],
    rotation=25,
    ha="right"
)

plt.ylabel("记录数")
plt.title("数据质量问题处理前后对比")
plt.legend()
plt.tight_layout()
plt.show()

# ------------------------------------------------------------
# 图表：评分分布
# ------------------------------------------------------------

rating_counts = (
    df["rating"]
    .dropna()
    .value_counts()
    .sort_index()
)

if not rating_counts.empty:
    plt.figure(figsize=(8, 5))

    plt.bar(
        rating_counts.index.astype(str),
        rating_counts.values
    )

    plt.xlabel("评分")
    plt.ylabel("评论数量")
    plt.title("商品评论评分分布")
    plt.tight_layout()
    plt.show()

# ------------------------------------------------------------
# 图表：月度评论数量
# ------------------------------------------------------------

if not monthly_df.empty:

    monthly_plot = monthly_df.copy()

    monthly_plot["月份日期"] = (
        monthly_plot["月份"]
        .dt.to_timestamp()
    )

    fig, ax = plt.subplots(figsize=(13, 5))

    ax.plot(
        monthly_plot["月份日期"],
        monthly_plot["评论数量"],
        marker="o",
        markersize=3,
        linewidth=1.5
    )

    ax.set_xlabel("月份")
    ax.set_ylabel("评论数量")
    ax.set_title("月度评论数量变化趋势")


    month_count = len(monthly_plot)

    if month_count > 1:
        interval = max(
            1,
            math.ceil(month_count / 12)
        )

        ax.xaxis.set_major_locator(
            mdates.MonthLocator(interval=interval)
        )

        ax.xaxis.set_major_formatter(
            mdates.DateFormatter("%Y-%m")
        )

    fig.autofmt_xdate(rotation=30)
    ax.grid(axis="y", linestyle="--", alpha=0.35)

    plt.tight_layout()
    plt.show()

# ------------------------------------------------------------
# 图表：处理前后评论总量
# ------------------------------------------------------------

plt.figure(figsize=(7, 5))

plt.bar(
    ["处理前", "处理后"],
    [before_rows, after_rows]
)

plt.ylabel("评论数量")
plt.title("数据清洗前后评论数量对比")
plt.tight_layout()
plt.show()

# ------------------------------------------------------------
# 图表：已有特征文件记录规模
# ------------------------------------------------------------

feature_plot = feature_summary_df[
    feature_summary_df["记录数"].notna()
].copy()

if not feature_plot.empty:
    feature_plot["记录数"] = pd.to_numeric(
        feature_plot["记录数"],
        errors="coerce"
    )

    feature_plot = feature_plot.dropna(
        subset=["记录数"]
    )

    plt.figure(figsize=(10, 6))

    plt.barh(
        feature_plot["数据文件"],
        feature_plot["记录数"]
    )

    plt.xlabel("记录数")
    plt.ylabel("特征文件")
    plt.title("各特征文件数据规模")
    plt.tight_layout()
    plt.show()

# ------------------------------------------------------------
# 图表：评分缺失与 ID 缺失
# ------------------------------------------------------------

id_fields = [
    "asin",
    "parent_asin",
    "user_id",
]

id_missing_values = [
    missing_count(df[col])
    for col in id_fields
]

plt.figure(figsize=(8, 5))

plt.bar(
    id_fields,
    id_missing_values
)

plt.xlabel("字段")
plt.ylabel("缺失记录数")
plt.title("用户与商品关联字段缺失情况")
plt.tight_layout()
plt.show()

# ============================================================
# 十五、实验总结
# ============================================================

print_title("数据预处理实验总结")

print(f"原始评论记录数：{before_rows:,}")
print(f"清洗后评论记录数：{after_rows:,}")

print(f"原始完整重复记录数：{duplicate_before:,}")
print(f"规范化后重复记录数：{normalized_duplicate_before:,}")
print(f"实际删除重复记录数：{removed_duplicates:,}")

print(
    f"评分非法值处理数量："
    f"{invalid_rating_count:,}"
)

print(
    f"时间戳异常处理数量："
    f"{invalid_timestamp_count:,}"
)

print(
    f"日期恢复数量："
    f"{int(recover_mask.sum()):,}"
)

print(
    f"处理后评分有效记录数："
    f"{int(df['rating'].notna().sum()):,}"
)

print(
    f"处理后有效评论正文数："
    f"{int((df['text'].str.len() > 0).sum()):,}"
)

print(
    f"处理后有效用户 ID 数："
    f"{int(df['user_id'].notna().sum()):,}"
)

print(
    f"处理后有效商品 Parent ASIN 数："
    f"{int(df['parent_asin'].notna().sum()):,}"
)

print("\n实验完成。")

