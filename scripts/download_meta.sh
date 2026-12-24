#!/usr/bin/env bash
cd /d/AmazonReviews/data/source
url="https://hf-mirror.com/datasets/McAuley-Lab/Amazon-Reviews-2023/resolve/main/raw/meta_categories/meta_Electronics.jsonl"
out="meta_Electronics.jsonl"; size=5246144134
for i in $(seq 1 100); do
  cur=$(stat -c%s "$out" 2>/dev/null || echo 0)
  if [ "$cur" -ge "$size" ]; then echo "[done] $out $cur"; break; fi
  echo "[start] $out attempt=$i have=$cur/$size $(date +%H:%M:%S)"
  curl -L -C - --connect-timeout 30 --speed-limit 10240 --speed-time 120 -o "$out" "$url" || echo "[curl-exit] $? $(date +%H:%M:%S)"
  sleep 5
done
echo "[all-finished] $(date +%H:%M:%S)"
