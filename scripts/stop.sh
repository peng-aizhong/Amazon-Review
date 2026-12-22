#!/usr/bin/env bash
set -euo pipefail

project_dir="$(cd "$(dirname "$0")/.." && pwd)"
cd "$project_dir"

docker compose down
echo "容器已停止，Spark 分析结果卷已保留。"
