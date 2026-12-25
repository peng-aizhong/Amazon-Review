#!/usr/bin/env bash
# 断点续传循环：网络抖动自动重试，直到文件达到预期大小
url="$1"; out="$2"; want="$3"; log="$4"
for i in $(seq 1 200); do
  cur=$(stat -c %s "$out" 2>/dev/null || echo 0)
  if [ "$want" != "0" ] && [ "$cur" -ge "$want" ]; then echo "DONE $out $cur"; exit 0; fi
  curl -L -C - -sS --connect-timeout 20 --speed-limit 512 --speed-time 40 -o "$out" "$url" 2>>"$log" || true
  sleep 2
done
echo "GIVEUP $out"; exit 1
