#!/usr/bin/env bash
# 跨集群时钟冲突修复的一键验收：
#   1) go vet；2) 全量构建；3) 全量单测；4) xcluster 竞态检测；
#   5) 构建精简验收驱动并运行六项指标，落盘 JSON 证据；
#   6) 打印证据关键字段。任一环节失败立即非零退出。
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
export PATH="${PATH}:/usr/local/go/bin"

mkdir -p artifacts/verify

echo "== [1/6] go vet（xcluster + 验收驱动）=="
go vet ./internal/xcluster/... ./cmd/xsyncverify/...

echo "== [2/6] go build ./... =="
go build ./...

echo "== [3/6] go test ./... -count=1 =="
go test ./... -count=1

echo "== [4/6] go test -race（跨集群同步核心）=="
if command -v gcc >/dev/null 2>&1; then
	CGO_ENABLED=1 go test -race -count=1 ./internal/xcluster/...
else
	echo "[跳过] 未找到 gcc，无法运行竞态检测"
fi

echo "== [5/6] 构建并运行验收驱动（300 轮事故 + 300 轮等时钟边界）=="
go build -trimpath -ldflags="-s -w" -o artifacts/verify/xsyncverify ./cmd/xsyncverify
./artifacts/verify/xsyncverify \
	--rounds 300 \
	--boundary-rounds 300 \
	--latency-samples 200000 \
	--readers 4 \
	--out artifacts/xcluster-report.json \
	2>&1 | tee artifacts/verify/xsyncverify.log

echo "== [6/6] 验收证据关键字段 =="
grep -E '"pass"|"id"|"wrongOverwrites"|"rollbacks"|"naiveRollbacks"|"p99Ns"|"hwmBytes"|"tieMismatches"|"observedClockRegressions"' \
	artifacts/xcluster-report.json | head -80 || true

echo
echo "验收证据：artifacts/xcluster-report.json、artifacts/verify/xsyncverify.log"
