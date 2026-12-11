#!/usr/bin/env bash
# 跨地域复制滞后 / 积压 / 切换丢失修复的一键验收：
#   1) go vet 全仓；2) 全量单测；3) 复制核心包竞态检测；
#   4) 构建主入口 cmd/store 与精简验收驱动 cmd/lagcheck；
#   5) 主入口 demo / lagcheck 子命令冒烟；
#   6) 运行七条验收指标并落盘 JSON 证据。
# 任一环节失败立即非零退出。
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

mkdir -p artifacts/verify

echo "== [1/6] go vet ./... =="
go vet ./...

echo "== [2/6] go test -count=1 ./... =="
go test -count=1 ./...

echo "== [3/6] go test -race（crossdc/lagmon/health/replicate/failover）=="
go test -race -count=1 \
  ./internal/crossdc/... \
  ./internal/lagmon/... \
  ./internal/health/... \
  ./internal/replicate/... \
  ./internal/failover/...

echo "== [4/6] 构建主入口与验收驱动 =="
go build -o artifacts/verify/gostore ./cmd/store
go build -trimpath -ldflags="-s -w" -o artifacts/verify/lagcheck ./cmd/lagcheck
ls -lh artifacts/verify/gostore artifacts/verify/lagcheck

echo "== [5/6] 主入口冒烟：gostore demo / gostore lagcheck =="
./artifacts/verify/gostore demo
./artifacts/verify/gostore lagcheck > artifacts/verify/store-lagcheck.log 2>&1
tail -n 4 artifacts/verify/store-lagcheck.log

echo "== [6/6] 完整验收驱动（RSS 口径为精简驱动进程 VmHWM 峰值）=="
./artifacts/verify/lagcheck --out artifacts/lagcheck-report.json 2>&1 | tee artifacts/verify/lagcheck.log

echo
echo "验收证据：artifacts/lagcheck-report.json、artifacts/verify/lagcheck.log、artifacts/verify/store-lagcheck.log"
