package com.amazonreviews.rag

import java.io.File
import java.nio.file.{Files, Paths}
import java.util.concurrent.Callable

import ai.onnxruntime.{OrtEnvironment, OrtSession, OnnxTensor}

/**
 * 文本向量化服务。
 *  - 主实现：ONNX Runtime 加载 bge-small-en-v1.5（384 维，英文），CLS/句向量 + L2 归一化；
 *  - 回退实现：确定性哈希词袋向量（模型缺失时保证链路可用，语义质量降级）。
 * 同一进程内查询向量与文档向量必须出自同一实现，实例由伴生对象单例持有。
 */
trait EmbeddingService {
  def dimension: Int
  def modelName: String
  /** 批量向量化，返回已 L2 归一化的向量 */
  def embed(texts: Seq[String]): Array[Array[Float]]
  def embedOne(text: String): Array[Float] = embed(Seq(text)).head
  def close(): Unit = ()
}

object EmbeddingService {

  @volatile private var instance: EmbeddingService = _

  def get(): EmbeddingService = {
    if (instance == null) synchronized {
      if (instance == null) instance = create()
    }
    instance
  }

  def isOnnx: Boolean = instance != null && instance.isInstanceOf[OnnxEmbeddingService]

  private def create(): EmbeddingService = {
    val dir = sys.env.getOrElse("RAG_MODEL_DIR",
      "D:\\AmazonReviews\\models\\bge-small-en-v1.5")
    // 优先 int8 量化模型（CPU 提速 2-4 倍），回退 fp32
    val model = Seq("model_int8.onnx", "model.onnx")
      .map(f => Paths.get(dir, f)).find(Files.exists(_)).orNull
    val vocab = Paths.get(dir, "vocab.txt")
    if (model != null && Files.exists(vocab)) {
      try {
        val svc = new OnnxEmbeddingService(dir, model.getFileName.toString)
        System.err.println(s"[rag-embed] ONNX ${model.getFileName} loaded, dim=${svc.dimension}")
        svc
      } catch {
        case e: Throwable =>
          System.err.println(s"[rag-embed] ONNX init failed (${e.getMessage}), fallback to hash vectors")
          new HashEmbeddingService()
      }
    } else {
      System.err.println(s"[rag-embed] model not found at $dir, fallback to hash vectors")
      new HashEmbeddingService()
    }
  }
}

/** bge-small-en-v1.5 ONNX 推理 */
class OnnxEmbeddingService(modelDir: String, modelFile: String = "model.onnx") extends EmbeddingService {

  private val env = OrtEnvironment.getEnvironment
  private val opts = new OrtSession.SessionOptions()
  opts.setIntraOpNumThreads(2)
  private val session = env.createSession(new File(modelDir, modelFile).getAbsolutePath, opts)
  private val tokenizer = new BertTokenizer(Paths.get(modelDir, "vocab.txt"), maxLen = 128)

  private val inputNames: Set[String] = session.getInputNames.toArray.map(_.toString).toSet
  private val outputNames: Array[String] = session.getOutputNames.toArray.map(_.toString)

  /** 优先 sentence_embedding（部分导出含池化），否则取 last_hidden_state 的 CLS */
  private val pooledOutput: String =
    outputNames.find(_.contains("sentence")).getOrElse {
      outputNames.find(_.contains("last_hidden")).getOrElse(outputNames.head)
    }

  override def dimension: Int = {
    val info = session.getOutputInfo.get(pooledOutput)
    val shape = info.getInfo.asInstanceOf[ai.onnxruntime.TensorInfo].getShape
    // [1, dim] 或 [1, seq, dim]
    if (shape.length >= 2) shape(shape.length - 1).toInt else 384
  }

  override def modelName: String =
    if (modelFile.toLowerCase.contains("int8")) "bge-small-en-v1.5(onnx-int8)"
    else "bge-small-en-v1.5(onnx-fp32)"

  private val embedPool = java.util.concurrent.Executors.newFixedThreadPool(
    Math.min(8, Math.max(2, Runtime.getRuntime.availableProcessors() / 2)))

  override def embed(texts: Seq[String]): Array[Array[Float]] = {
    if (texts.isEmpty) return Array.empty
    // 按长度排序分桶：同批 padding 浪费最小，CPU 吞吐显著提升
    val batchSize = 16
    val indexed = texts.zipWithIndex.sortBy(_._1.length)
    val results = new java.util.concurrent.ConcurrentHashMap[Int, Array[Float]]()
    val batches = indexed.grouped(batchSize).toSeq
    val futures = batches.map { b =>
      embedPool.submit(new Callable[Unit] {
        override def call(): Unit = {
          val vecs = embedBatch(b.map(_._1))
          b.zip(vecs).foreach { case ((_, origIdx), v) => results.put(origIdx, v) }
        }
      })
    }
    futures.foreach(_.get())
    Array.tabulate(texts.length)(i => results.get(i))
  }

  private def embedBatch(batch: Seq[String]): Array[Array[Float]] = {
    val encoded = batch.map(tokenizer.encode)
    val maxLen = encoded.map(_._1.length).max
    val n = batch.length

    val ids = Array.fill(n * maxLen)(tokenizer.padId.toLong)
    val mask = Array.fill(n * maxLen)(0L)
    val types = Array.fill(n * maxLen)(0L)
    encoded.zipWithIndex.foreach { case ((idArr, maskArr), i) =>
      var j = 0
      while (j < idArr.length) {
        ids(i * maxLen + j) = idArr(j)
        mask(i * maxLen + j) = maskArr(j)
        j += 1
      }
    }

    val idTensor = OnnxTensor.createTensor(env, java.nio.LongBuffer.wrap(ids), Array(n.toLong, maxLen.toLong))
    val maskTensor = OnnxTensor.createTensor(env, java.nio.LongBuffer.wrap(mask), Array(n.toLong, maxLen.toLong))
    val typeTensor = OnnxTensor.createTensor(env, java.nio.LongBuffer.wrap(types), Array(n.toLong, maxLen.toLong))

    try {
      val inputs = new java.util.HashMap[String, OnnxTensor]()
      inputs.put("input_ids", idTensor)
      if (inputNames.contains("attention_mask")) inputs.put("attention_mask", maskTensor)
      if (inputNames.contains("token_type_ids")) inputs.put("token_type_ids", typeTensor)

      val results = session.run(inputs)
      try {
        val outTensor = results.get(pooledOutput).get().asInstanceOf[OnnxTensor]
        val shape = outTensor.getInfo.getShape
        val buf = outTensor.getFloatBuffer
        val dim = shape(shape.length - 1).toInt
        val out = Array.ofDim[Float](n, dim)
        if (shape.length == 3) {
          // [n, seq, dim] -> CLS = 位置 0
          buf.position(0)
          var i = 0
          while (i < n) {
            buf.position(i * shape(1).toInt * dim)
            buf.get(out(i), 0, dim)
            i += 1
          }
        } else {
          // [n, dim]
          buf.position(0)
          var i = 0
          while (i < n) {
            buf.get(out(i), 0, dim)
            i += 1
          }
        }
        out.map(v => L2Norm.l2normalize(v))
      } finally results.close()
    } finally {
      idTensor.close(); maskTensor.close(); typeTensor.close()
    }
  }

  override def close(): Unit = { embedPool.shutdown(); session.close() }
}

/**
 * 回退向量：确定性哈希词袋（两段哈希→桶下标+符号）。
 * 无语义泛化能力，仅保证混合检索链路在缺模型时可运行。
 */
class HashEmbeddingService extends EmbeddingService {
  override def dimension: Int = 256
  override def modelName: String = "hash-bag-fallback"
  override def embed(texts: Seq[String]): Array[Array[Float]] =
    texts.map { t =>
      val v = Array.fill(dimension)(0f)
      t.toLowerCase.split("[^a-z0-9']+").filter(_.length > 1).foreach { w =>
        var h = 0x811c9dc5
        w.foreach { c => h = (h ^ c) * 0x01000193 }
        val idx = Math.floorMod(h, dimension)
        v(idx) += (if ((h & 1) == 0) 1f else -1f)
      }
      L2Norm.l2normalize(v)
    }.toArray
}

object L2Norm {
  def l2normalize(v: Array[Float]): Array[Float] = {
    var sum = 0.0
    var i = 0
    while (i < v.length) { sum += v(i).toDouble * v(i); i += 1 }
    val norm = Math.sqrt(sum)
    if (norm > 1e-12) {
      var j = 0
      while (j < v.length) { v(j) = (v(j) / norm).toFloat; j += 1 }
    }
    v
  }
}
