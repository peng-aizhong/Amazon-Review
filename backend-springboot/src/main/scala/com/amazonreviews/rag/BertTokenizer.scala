package com.amazonreviews.rag

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import java.text.Normalizer

import scala.jdk.CollectionConverters._

/**
 * BERT WordPiece 分词器（bge-small-en-v1.5 配套 vocab.txt）。
 * 仅实现英文场景所需的基本规范化 + 贪心最长匹配 WordPiece。
 */
class BertTokenizer(vocabPath: Path, maxLen: Int = 256) {

  private val vocab: Map[String, Int] = {
    val lines = Files.readAllLines(vocabPath, StandardCharsets.UTF_8).asScala
    lines.zipWithIndex.map { case (t, i) => t.trim -> i }.filter(_._1.nonEmpty).toMap
  }

  val padId: Int = vocab.getOrElse("[PAD]", 0)
  val unkId: Int = vocab.getOrElse("[UNK]", 100)
  val clsId: Int = vocab.getOrElse("[CLS]", 101)
  val sepId: Int = vocab.getOrElse("[SEP]", 102)

  /** 小写化 + 去音标 + 按空白/标点切分（保留数字与单引号词） */
  private def basicTokens(text: String): Array[String] = {
    val cleaned = Normalizer.normalize(text.toLowerCase, Normalizer.Form.NFD)
      .replaceAll("\\p{M}+", "")
    cleaned.split("[^a-z0-9']+").map(_.trim).filter(_.nonEmpty)
  }

  /** 贪心最长匹配 WordPiece；无法匹配时输出 [UNK] */
  private def wordPiece(token: String): Seq[String] = {
    if (token.length > 100) return Seq("[UNK]")
    val out = scala.collection.mutable.ArrayBuffer[String]()
    var start = 0
    var bad = false
    while (start < token.length && !bad) {
      var end = token.length
      var cur: String = null
      while (start < end && cur == null) {
        var sub = token.substring(start, end)
        if (start > 0) sub = "##" + sub
        if (vocab.contains(sub)) cur = sub
        else end -= 1
      }
      if (cur == null) { bad = true; out.clear(); out += "[UNK]" }
      else { out += cur; start = end }
    }
    out.toSeq
  }

  /** 编码为 input_ids / attention_mask（不补 padding，按批次动态对齐） */
  def encode(text: String): (Array[Long], Array[Long]) = {
    val pieces = basicTokens(text).flatMap(wordPiece)
    val maxContent = maxLen - 2
    val ids = (Seq(clsId) ++ pieces.take(maxContent).map(vocab.getOrElse(_, unkId)) ++ Seq(sepId)).map(_.toLong)
    val mask = Array.fill(ids.length)(1L)
    (ids.toArray, mask)
  }

  def vocabSize: Int = vocab.size
}
