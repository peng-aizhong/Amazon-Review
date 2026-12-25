# -*- coding: utf-8 -*-
"""BERT/DistilBERT 情感二分类微调（评分派生弱标签，与 Spark 基线同商品隔离划分）。

用法示例（MX450 2GB，先小规模试跑）：
  D:/python311/python.exe python-algorithms/bert-finetune/train_sentiment.py \
      --max-train 20000 --max-eval 4000 --epochs 1 --batch-size 8 --grad-accum 4
全量训练：
  D:/python311/python.exe python-algorithms/bert-finetune/train_sentiment.py \
      --epochs 3 --batch-size 8 --grad-accum 4 --export-onnx
"""
import argparse
import hashlib
import json
import os
import random
import shutil
import time
from collections import Counter

import numpy as np
import pyarrow.parquet as pq
import torch
import torch.nn as nn
from sklearn.metrics import accuracy_score, auc, confusion_matrix, f1_score, roc_auc_score
from torch.utils.data import DataLoader, Dataset
from transformers import AutoModelForSequenceClassification, AutoTokenizer, get_linear_schedule_with_warmup

CLEAN_PARQUET = r"D:\AmazonReviews\data\collect\processed\reviews_clean.parquet"
BASE_MODEL_DIR = r"D:\AmazonReviews\models\bert-sentiment-base"
DEFAULT_OUT = r"D:\AmazonReviews\models\bert-sentiment-finetuned"


def set_seed(seed: int):
    random.seed(seed)
    np.random.seed(seed)
    torch.manual_seed(seed)
    torch.cuda.manual_seed_all(seed)


def split_bucket(parent_asin: str) -> int:
    """与 SentimentClassificationJob.scala 完全一致的商品级哈希划分。"""
    return int(hashlib.sha256(parent_asin.encode("utf-8")).hexdigest()[:8], 16) % 100


def load_rows(max_train: int = 0, max_eval: int = 0):
    t = pq.read_table(CLEAN_PARQUET, columns=["parent_asin", "rating", "title", "text"])
    asins = t["parent_asin"].to_pylist()
    ratings = t["rating"].to_pylist()
    titles = t["title"].to_pylist()
    texts = t["text"].to_pylist()
    buckets = {"train": [], "validation": [], "test": []}
    for asin, r, title, txt in zip(asins, ratings, titles, texts):
        if r is None or (r < 4.0 and r > 2.0):
            continue
        content = " ".join(x.strip() for x in (title or "", txt or "") if x).strip()
        if len(content) < 20:
            continue
        b = split_bucket(asin or "")
        sp = "train" if b < 70 else ("validation" if b < 85 else "test")
        buckets[sp].append((content, 1.0 if r >= 4.0 else 0.0))
    rng = random.Random(42)
    for k in buckets:
        rng.shuffle(buckets[k])
    if max_train > 0:
        buckets["train"] = buckets["train"][:max_train]
    if max_eval > 0:
        buckets["validation"] = buckets["validation"][:max_eval]
        buckets["test"] = buckets["test"][:max_eval]
    return buckets


class ReviewDataset(Dataset):
    def __init__(self, rows, tokenizer, max_len: int):
        self.labels = [int(y) for _, y in rows]
        contents = [x for x, _ in rows]
        enc = tokenizer(contents, truncation=True, max_length=max_len, padding=False)
        self.input_ids = enc["input_ids"]
        self.attention_mask = enc["attention_mask"]

    def __len__(self):
        return len(self.labels)

    def __getitem__(self, i):
        return {
            "input_ids": self.input_ids[i],
            "attention_mask": self.attention_mask[i],
            "labels": self.labels[i],
        }


def collate(batch, pad_id: int):
    max_len = max(len(x["input_ids"]) for x in batch)
    ids, mask, labels = [], [], []
    for x in batch:
        n = max_len - len(x["input_ids"])
        ids.append(x["input_ids"] + [pad_id] * n)
        mask.append(x["attention_mask"] + [0] * n)
        labels.append(x["labels"])
    return (
        torch.tensor(ids, dtype=torch.long),
        torch.tensor(mask, dtype=torch.long),
        torch.tensor(labels, dtype=torch.long),
    )


@torch.no_grad()
def evaluate(model, loader, device, use_fp16: bool):
    model.eval()
    ys, ps = [], []
    for ids, mask, labels in loader:
        ids, mask = ids.to(device), mask.to(device)
        with torch.amp.autocast("cuda", dtype=torch.float16, enabled=use_fp16):
            logits = model(input_ids=ids, attention_mask=mask).logits
        prob = torch.softmax(logits.float(), dim=-1)[:, 1].cpu().numpy()
        ps.extend(prob.tolist())
        ys.extend(labels.tolist())
    y = np.array(ys)
    p = np.array(ps)
    pred = (p >= 0.5).astype(int)
    tn, fp, fn, tp = confusion_matrix(y, pred, labels=[0, 1]).ravel()
    return {
        "accuracy": round(float(accuracy_score(y, pred)), 4),
        "macro_f1": round(float(f1_score(y, pred, average="macro")), 4),
        "auc": round(float(roc_auc_score(y, p)), 4),
        "tp": int(tp), "fp": int(fp), "tn": int(tn), "fn": int(fn),
        "pos_rate": round(float(y.mean()), 4),
    }


class OnnxWrapper(nn.Module):
    """兼容项目 BertTokenizer.scala 的三输入签名（忽略 token_type_ids）。"""
    def __init__(self, model):
        super().__init__()
        self.model = model

    def forward(self, input_ids, attention_mask, token_type_ids):
        kept_ids = input_ids + (token_type_ids - token_type_ids)
        return self.model(input_ids=kept_ids, attention_mask=attention_mask).logits


def export_onnx(model, tokenizer, out_dir: str):
    model.eval()
    try:
        model.config._attn_implementation = "eager"
        if hasattr(model, "model") and hasattr(model.model, "config"):
            model.model.config._attn_implementation = "eager"
    except Exception:
        pass
    onnx_path = os.path.join(out_dir, "model.onnx")
    dummy = torch.ones((1, 32), dtype=torch.long)
    wrapper = OnnxWrapper(model).cpu()
    torch.onnx.export(
        wrapper,
        (dummy, dummy, dummy),
        onnx_path,
        input_names=["input_ids", "attention_mask", "token_type_ids"],
        output_names=["logits"],
        dynamic_axes={
            "input_ids": {0: "batch", 1: "sequence"},
            "attention_mask": {0: "batch", 1: "sequence"},
            "token_type_ids": {0: "batch", 1: "sequence"},
            "logits": {0: "batch"},
        },
        opset_version=17,
        do_constant_folding=True,
    )
    shutil.copyfile(os.path.join(BASE_MODEL_DIR, "vocab.txt"), os.path.join(out_dir, "vocab.txt"))
    try:
        from onnxruntime.quantization import QuantType, quantize_dynamic
        quantize_dynamic(onnx_path, os.path.join(out_dir, "model_int8.onnx"),
                         weight_type=QuantType.QUInt8)
        print("[export] int8 ONNX written")
    except Exception as e:
        print("[export] int8 quantization skipped:", e)
    print("[export] ONNX written:", onnx_path)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--epochs", type=int, default=3)
    ap.add_argument("--batch-size", type=int, default=8)
    ap.add_argument("--grad-accum", type=int, default=4)
    ap.add_argument("--max-len", type=int, default=128)
    ap.add_argument("--lr", type=float, default=2e-5)
    ap.add_argument("--max-train", type=int, default=0)
    ap.add_argument("--max-eval", type=int, default=0)
    ap.add_argument("--out-dir", default=DEFAULT_OUT)
    ap.add_argument("--export-onnx", action="store_true")
    ap.add_argument("--eval-only", action="store_true", help="仅加载已保存权重做验证/测试与导出")
    ap.add_argument("--train-sec", type=float, default=0.0)
    ap.add_argument("--seed", type=int, default=42)
    args = ap.parse_args()

    set_seed(args.seed)
    device = torch.device("cuda" if torch.cuda.is_available() else "cpu")
    print(f"[setup] device={device} params={vars(args)}", flush=True)
    t0 = time.time()
    buckets = load_rows(args.max_train, args.max_eval)
    print("[data] sizes:", {k: len(v) for k, v in buckets.items()},
          "train labels:", Counter(y for _, y in buckets["train"]),
          f"({time.time()-t0:.1f}s)", flush=True)

    tokenizer = AutoTokenizer.from_pretrained(BASE_MODEL_DIR)
    model = AutoModelForSequenceClassification.from_pretrained(BASE_MODEL_DIR, num_labels=2)
    model.to(device)
    model.train()

    pad_id = tokenizer.pad_token_id or tokenizer.eos_token_id or 0
    collate_fn = lambda b: collate(b, pad_id)
    train_loader = DataLoader(ReviewDataset(buckets["train"], tokenizer, args.max_len),
                              batch_size=args.batch_size, shuffle=True, collate_fn=collate_fn)
    val_loader = DataLoader(ReviewDataset(buckets["validation"], tokenizer, args.max_len),
                            batch_size=args.batch_size * 2, collate_fn=collate_fn)
    test_loader = DataLoader(ReviewDataset(buckets["test"], tokenizer, args.max_len),
                             batch_size=args.batch_size * 2, collate_fn=collate_fn)

    counts = Counter(int(y) for _, y in buckets["train"])
    n_all = sum(counts.values())
    class_weights = torch.tensor([n_all / (2.0 * counts[0]), n_all / (2.0 * counts[1])],
                                 dtype=torch.float32, device=device)
    print("[setup] class_weights:", class_weights.tolist(), flush=True)

    total_steps = max(1, (len(train_loader) // args.grad_accum + 1) * args.epochs)
    optimizer = torch.optim.AdamW(model.parameters(), lr=args.lr, weight_decay=0.01)
    scheduler = get_linear_schedule_with_warmup(optimizer, int(0.1 * total_steps), total_steps)
    scaler = torch.amp.GradScaler("cuda", enabled=(device.type == "cuda"))
    use_fp16 = device.type == "cuda"

    history = []
    best_f1 = -1.0
    os.makedirs(args.out_dir, exist_ok=True)
    if not args.eval_only:
        for epoch in range(args.epochs):
            ep_t0 = time.time()
            running = 0.0
            optimizer.zero_grad()
            for step, (ids, mask, labels) in enumerate(train_loader, 1):
                ids, mask, labels = ids.to(device), mask.to(device), labels.to(device)
                with torch.amp.autocast("cuda", dtype=torch.float16, enabled=use_fp16):
                    logits = model(input_ids=ids, attention_mask=mask).logits
                    loss = nn.functional.cross_entropy(logits, labels, weight=class_weights)
                scaler.scale(loss / args.grad_accum).backward()
                running += loss.item()
                if step % args.grad_accum == 0 or step == len(train_loader):
                    scaler.unscale_(optimizer)
                    torch.nn.utils.clip_grad_norm_(model.parameters(), 1.0)
                    scaler.step(optimizer)
                    scaler.update()
                    scheduler.step()
                    optimizer.zero_grad()
                if step % max(1, len(train_loader) // 5) == 0:
                    print(f"[train] epoch={epoch+1} step={step}/{len(train_loader)} "
                          f"loss={running/step:.4f}", flush=True)
            val = evaluate(model, val_loader, device, use_fp16)
            print(f"[eval] epoch={epoch+1} val={val} ({time.time()-ep_t0:.1f}s)", flush=True)
            history.append({"epoch": epoch + 1, "val": val})
            if val["macro_f1"] > best_f1:
                best_f1 = val["macro_f1"]
                model.save_pretrained(args.out_dir)
                tokenizer.save_pretrained(args.out_dir)

    sf = os.path.join(args.out_dir, "model.safetensors")
    binp = os.path.join(args.out_dir, "pytorch_model.bin")
    if os.path.exists(sf):
        from safetensors.torch import load_file
        model.load_state_dict(load_file(sf, device="cpu"))
    elif os.path.exists(binp):
        model.load_state_dict(torch.load(binp, map_location="cpu", weights_only=True))
    model.to(device)
    val = evaluate(model, val_loader, device, use_fp16)
    print("[eval] best val=", val, flush=True)
    if args.eval_only:
        history.append({"epoch": "best", "val": val})
    test = evaluate(model, test_loader, device, use_fp16)
    result = {"args": vars(args), "history": history, "validation_best": val, "test": test,
              "train_sec": args.train_sec or round(time.time() - t0, 1),
              "elapsed_sec": round(time.time() - t0, 1)}
    with open(os.path.join(args.out_dir, "metrics.json"), "w", encoding="utf-8") as f:
        json.dump(result, f, ensure_ascii=False, indent=2)
    print("[done] test=", test, flush=True)
    if args.export_onnx:
        export_onnx(model, tokenizer, args.out_dir)


if __name__ == "__main__":
    main()
