#!/usr/bin/env bash
set -euo pipefail

project_dir="$(cd "$(dirname "$0")/.." && pwd)"
cd "$project_dir"

if ! command -v docker >/dev/null 2>&1; then
  echo "错误：未找到 docker 命令。"
  exit 1
fi

if ! colima status >/dev/null 2>&1; then
  echo "启动 Colima Docker 引擎..."
  colima start --cpu 4 --memory 4 --disk 80 --runtime docker
fi

docker compose up -d
docker compose ps
echo
echo "前端： http://localhost:8080"
echo "后端： http://localhost:8085/api"
