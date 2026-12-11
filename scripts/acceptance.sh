#!/usr/bin/env bash
# 投票故障修复的一键验收：
#   1) 全量单测；2) term/election 竞态检测；3) 构建精简验收驱动；
#   4) 运行六条验收指标并落盘 JSON 证据。
# 任一环节失败立即非零退出。
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

mkdir -p artifacts/verify

echo "== [1/4] go vet =="
go vet ./internal/term/... ./internal/election/... ./cmd/votecheck/...

echo "== [2/4] go test ./... =="
go test ./...

echo "== [3/4] go test -race（投票核心 + 选举集群）=="
go test -race -count=1 ./internal/term/... ./internal/election/...

echo "== [4/4] 构建并运行验收驱动（RSS 口径为精简二进制峰值常驻）=="
go build -trimpath -ldflags="-s -w" -o artifacts/verify/votecheck ./cmd/votecheck
./artifacts/verify/votecheck \
  --rounds 500 \
  --writes 1200 \
  --out artifacts/votecheck-report.json \
  2>&1 | tee artifacts/verify/votecheck.log

echo
echo "验收证据：artifacts/votecheck-report.json、artifacts/verify/votecheck.log"
