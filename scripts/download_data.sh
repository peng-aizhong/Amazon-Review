#!/usr/bin/env bash
cd /d/AmazonReviews/data/source
dl() {
  url="$1"; out="$2"; size="$3"
  for i in $(seq 1 100); do
    cur=$(stat -c%s "$out" 2>/dev/null || echo 0)
    if [ "$cur" -ge "$size" ]; then echo "[done] $out $cur"; return 0; fi
    echo "[start] $out attempt=$i have=$cur/$size $(date +%H:%M:%S)"
    curl -L -C - --connect-timeout 30 --speed-limit 10240 --speed-time 120 -o "$out" "$url" || echo "[curl-exit] $? $(date +%H:%M:%S)"
    sleep 5
  done
}
dl "https://hf-mirror.com/datasets/McAuley-Lab/Amazon-Reviews-2023/resolve/main/raw/review_categories/Electronics.jsonl" Electronics.jsonl 22616233652
dl "https://hf-mirror.com/datasets/McAuley-Lab/Amazon-Reviews-2023/resolve/main/raw/meta_categories/meta_Electronics.jsonl" meta_Electronics.jsonl 5246144134
echo "[all-finished] $(date +%H:%M:%S)"
