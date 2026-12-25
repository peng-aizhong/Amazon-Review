#!/usr/bin/env bash
set -euo pipefail

api_base="${AMAZON_REVIEW_API:-http://127.0.0.1:8085/api}"
endpoints=(
  "/data/overview"
  "/data/users/overview"
  "/data/sentiment/metrics"
  "/data/sentiment/bert"
  "/data/trend/metrics"
  "/data/clusters/metrics"
  "/data/clusters/profile"
  "/data/explain/trend"
  "/data/explain/sentiment"
  "/data/explain/kmeans"
  "/data/risk/top"
  "/data/graph/overview"
  "/data/alerts"
  "/data/alerts/stats"
  "/data/flink/stats"
  "/stream/status"
  "/stream/live/status"
  "/experiments"
  "/ai/status"
  "/rag/status"
  "/rag/products/search?q=radio"
)

for endpoint in "${endpoints[@]}"; do
  response="$(curl -fsS --max-time 60 "$api_base$endpoint")"
  if [[ "$response" != *'"code":0'* ]]; then
    echo "FAIL $endpoint"
    echo "$response"
    exit 1
  fi
  echo "PASS $endpoint"
done

echo "Smoke tests passed."
