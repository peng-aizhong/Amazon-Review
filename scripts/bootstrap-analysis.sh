#!/usr/bin/env bash
set -euo pipefail

api_base="${AMAZON_REVIEW_API:-http://127.0.0.1:8085/api}"
jobs=(review_stats anomaly sentiment kmeans explainability duplicate user_anomaly louvain graph_risk risk trend)

run_and_wait() {
  local job="$1"
  echo "提交作业：$job"
  curl -fsS -X POST "$api_base/jobs/run?job=$job" >/dev/null

  while true; do
    response="$(curl -fsS "$api_base/jobs/status/$job")"
    if [[ "$response" == *'"status":"SUCCESS"'* ]]; then
      echo "  $job 成功"
      return 0
    fi
    if [[ "$response" == *'"status":"FAILED"'* ]]; then
      echo "  $job 失败：$response"
      return 1
    fi
    sleep 5
  done
}

for job in "${jobs[@]}"; do
  run_and_wait "$job"
done

echo "全部分析作业完成：http://localhost:8080"
