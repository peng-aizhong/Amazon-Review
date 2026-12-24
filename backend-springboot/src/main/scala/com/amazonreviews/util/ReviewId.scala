package com.amazonreviews.util

import java.nio.charset.StandardCharsets
import java.security.MessageDigest

/**
 * 全局统一 review_id 定义（所有模块唯一实现）：
 *
 *   base = sha256_hex( user_id || parent_asin || timestamp || title || text )
 *   完全相同的重复记录按持久化顺序追加 _2、_3 …（冲突消歧）
 *
 * 与 python-algorithms/data-collection/backfill_review_id.py 中的 Python 实现逐字节一致：
 *   - 字段为 null 时按空串参与拼接
 *   - 分隔符 "||"
 *   - timestamp 为毫秒长整型的十进制字符串
 *
 * 采集阶段（CollectService）生成并持久化到 reviews_clean.review_id 与
 * review_text_features.review_id；Spark 作业与 RAG 构建优先读取该列，
 * 仅在列缺失时用本对象回退生成，保证跨模块 ID 可互相关联。
 */
object ReviewId {

  val Sep = "||"

  def sha256Hex(s: String): String =
    MessageDigest.getInstance("SHA-256")
      .digest(s.getBytes(StandardCharsets.UTF_8))
      .map("%02x".format(_)).mkString

  /** 不含冲突序号的基哈希 */
  def base(userId: String, parentAsin: String, timestamp: String, title: String, text: String): String =
    sha256Hex(s"$userId$Sep$parentAsin$Sep$timestamp$Sep$title$Sep$text")

  /** 冲突消歧后的最终 ID：n<=1 原样返回，否则追加 _n */
  def withSeq(base: String, n: Int): String =
    if (n <= 1) base else s"${base}_$n"
}
