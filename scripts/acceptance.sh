#!/usr/bin/env bash
# 冲突解决故障修复的一键验收：
#   1) gofmt 检查；2) go vet；3) 全量单测；
#   4) conflict/xcluster 竞态检测（多轮）；5) 构建并运行验收驱动（RSS 峰值口径）；
#   6) 写入 JSON 与日志证据。
# 任一环节失败立即非零退出。
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

mkdir -p artifacts/verify

echo "== [1/5] gofmt =="
unformatted="$(gofmt -l internal/conflict internal/xcluster cmd/conflictcheck)"
if [ -n "$unformatted" ]; then
  echo "以下文件未格式化："
  echo "$unformatted"
  exit 1
fi

echo "== [2/5] go vet =="
go vet ./internal/conflict/... ./internal/xcluster/... ./cmd/conflictcheck/...

echo "== [3/5] go test ./... =="
go test ./...

echo "== [4/5] go test -race（冲突收敛 + 跨集群归并，多轮） =="
go test -race -count=5 ./internal/conflict/ ./internal/xcluster/

echo "== [5/5] 构建并运行验收驱动（VmHWM 峰值常驻口径） =="
go build -trimpath -ldflags="-s -w" -o artifacts/verify/conflictcheck ./cmd/conflictcheck
./artifacts/verify/conflictcheck \
  --writes 1200 \
  --reads 1200 \
  --out artifacts/conflictcheck-report.json \
  2>&1 | tee artifacts/verify/conflictcheck.log

echo
echo "验收证据：artifacts/conflictcheck-report.json、artifacts/verify/conflictcheck.log"
