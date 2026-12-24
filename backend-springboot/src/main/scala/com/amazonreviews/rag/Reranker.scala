package com.amazonreviews.rag

import java.nio.file.{Files, Paths}

import ai.onnxruntime._

/**
 * 交叉编码器重排序（真正的 Reranker，区别于 RRF 排序融合）。
 *  模型：ms-marco-MiniLM-L-6-v2 cross-encoder（ONNX int8，约 23MB）
 *  输入：[CLS] query [SEP] doc [SEP] → logit（越大越相关）
 *
 * 模型缺失时 available=false，调用方保持 RRF 原序（不影响服务可用性）。
 * 目录可用环境变量 RERANK_MODEL_DIR 覆盖。
 */
object Reranker {

  private val modelDir: String =
    sys.env.getOrElse("RERANK_MODEL_DIR", "D:\\AmazonReviews\\models\\ms-marco-MiniLM-L-6-v2")

  val modelName: String = "ms-marco-MiniLM-L-6-v2(onnx-int8)"

  private lazy val modelPath: Option[java.nio.file.Path] =
    Seq("model_quantized.onnx", "model.onnx").map(f => Paths.get(modelDir, f)).find(Files.exists(_))

  def available: Boolean = modelPath.isDefined && Files.exists(Paths.get(modelDir, "vocab.txt"))

  private lazy val env = OrtEnvironment.getEnvironment

  private lazy val session: OrtSession = {
    val opts = new OrtSession.SessionOptions()
    opts.setIntraOpNumThreads(math.max(2, Runtime.getRuntime.availableProcessors() / 2))
    env.createSession(modelPath.get.toAbsolutePath.toString, opts)
  }

  private lazy val outputName: String =
    session.getOutputNames.iterator().next()

  private lazy val tokenizer = new BertTokenizer(Paths.get(modelDir, "vocab.txt"), maxLen = 256)

  private lazy val hasTypeIds: Boolean = session.getInputNames.contains("token_type_ids")

  /** 对 (query, docs) 逐对打分；异常/模型缺失返回全 0（调用方保持原序） */
  def scoreBatch(query: String, docs: Seq[String]): Array[Float] = {
    if (!available || docs.isEmpty) return Array.fill(docs.length)(0f)
    try {
      docs.grouped(16).flatMap { batch =>
        val enc = batch.map(d => tokenizer.encodePair(query, d))
        val maxLen = enc.map(_._1.length).max
        val n = batch.length
        val ids = Array.fill(n * maxLen)(tokenizer.padId.toLong)
        val mask = Array.fill(n * maxLen)(0L)
        val types = Array.fill(n * maxLen)(0L)
        enc.zipWithIndex.foreach { case ((idArr, maskArr, typeArr), i) =>
          var j = 0
          while (j < idArr.length) {
            ids(i * maxLen + j) = idArr(j)
            mask(i * maxLen + j) = maskArr(j)
            types(i * maxLen + j) = typeArr(j)
            j += 1
          }
        }
        val idT = OnnxTensor.createTensor(env, java.nio.LongBuffer.wrap(ids),
          Array(n.toLong, maxLen.toLong))
        val maskT = OnnxTensor.createTensor(env, java.nio.LongBuffer.wrap(mask),
          Array(n.toLong, maxLen.toLong))
        val typeT = OnnxTensor.createTensor(env, java.nio.LongBuffer.wrap(types),
          Array(n.toLong, maxLen.toLong))
        try {
          val inputs = new java.util.HashMap[String, OnnxTensor]()
          inputs.put("input_ids", idT)
          inputs.put("attention_mask", maskT)
          if (hasTypeIds) inputs.put("token_type_ids", typeT)
          val res = session.run(inputs)
          try {
            val out = res.get(outputName).get().asInstanceOf[OnnxTensor]
            val arr = new Array[Float](n)
            out.getFloatBuffer.get(arr)
            arr
          } finally res.close()
        } finally {
          idT.close(); maskT.close(); typeT.close()
        }
      }.toArray
    } catch {
      case e: Throwable =>
        System.err.println(s"[rerank] score failed: ${e.getMessage}")
        Array.fill(docs.length)(0f)
    }
  }
}
