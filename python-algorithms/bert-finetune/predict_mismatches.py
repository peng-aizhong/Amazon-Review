# -*- coding: utf-8 -*-
"""用 DistilBERT 微调 int8 ONNX 模型对文本-评分不一致案例逐条推理，输出对照结果。"""
import glob
import json
import os

import numpy as np
import onnxruntime as ort
import pyarrow.parquet as pq
from transformers import AutoTokenizer

BASE = r"D:\AmazonReviews\models\bert-sentiment-base"
MODEL = r"D:\AmazonReviews\models\bert-sentiment-finetuned\model_int8.onnx"
PARQUET_DIR = r"D:\AmazonReviews\data\analysis\sentiment_mismatch_examples"
OUT = r"D:\AmazonReviews\models\bert-sentiment-finetuned\mismatch_bert_predictions.json"


def main():
    rows = pq.read_table(sorted(glob.glob(os.path.join(PARQUET_DIR, "*.parquet")))).to_pylist()
    tok = AutoTokenizer.from_pretrained(BASE)
    sess = ort.InferenceSession(MODEL, providers=["CPUExecutionProvider"])
    texts = [((r.get("title") or "") + " " + (r.get("text_preview") or "")).strip() for r in rows]
    enc = tok(texts, truncation=True, max_length=128, padding=True, return_tensors="np")
    empty = np.zeros_like(enc["input_ids"], dtype=np.int64)
    logits = sess.run(None, {
        "input_ids": enc["input_ids"].astype(np.int64),
        "attention_mask": enc["attention_mask"].astype(np.int64),
        "token_type_ids": empty,
    })[0]
    e = np.exp(logits - logits.max(axis=1, keepdims=True))
    prob = e[:, 1] / e.sum(axis=1)
    out = []
    agree = 0
    for r, p in zip(rows, prob):
        pred = "positive" if p >= 0.5 else "negative"
        if pred == r.get("predicted_sentiment"):
            agree += 1
        out.append({
            "user_id": r["user_id"],
            "parent_asin": r["parent_asin"],
            "title": r.get("title") or "",
            "bert_positive_probability": round(float(p), 4),
            "bert_predicted_sentiment": pred,
        })
    with open(OUT, "w", encoding="utf-8") as f:
        json.dump(out, f, ensure_ascii=False)
    print(f"[done] {len(out)} rows -> {OUT} | agree with TF-IDF: {agree}/{len(out)} ({agree/len(out):.2%})")
    for r, o in list(zip(rows, out))[:5]:
        print(" ", (r["title"] or "")[:42], "| star", r["rating"], "| tfidf", r["predicted_sentiment"],
              f"{r['positive_probability']:.3f}", "| bert", o["bert_predicted_sentiment"],
              f"{o['bert_positive_probability']:.3f}")


if __name__ == "__main__":
    main()
