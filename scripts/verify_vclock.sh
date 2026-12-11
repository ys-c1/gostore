#!/usr/bin/env bash
# 向量时钟因果修复的验收闸门，逐条对应题目给出的验收口径：
#
#   1) 因果顺序判定 100% 正确      -> TestCompareRelationTable /
#                                    TestAcceptanceGate（独立 DAG 预言机 + 8000 差分对）
#   2) 300 条更新误判为 0          -> TestIncident300UpdatesZeroMisjudgment /
#                                    cmd/vclockcheck 事故回放（含朴素模型 300 误判对照）
#   3) 比较耗时 0.05 毫秒以内       -> TestComparisonLatencyUnder005ms + Benchmark*
#   4) 常驻内存 16MB 以内          -> cmd/vclockcheck 独立驱动按 /proc VmHWM 硬闸门
#   5) 并发写观测版本向量一致      -> TestConcurrentMetadataVectorsConsistent（-race）
#   6) 单节点写入边界不退化        -> TestSingleNodeWriterBoundaryNoRegression
#
# 用法：bash scripts/verify_vclock.sh
# 任一环节失败立即非零退出。
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

if ! command -v go >/dev/null 2>&1; then
  export PATH="${PATH}:/usr/local/go/bin:/usr/lib/go/bin"
fi
GO="${GO:-go}"
ART="$ROOT/artifacts/verify"
mkdir -p "$ART"

echo "== [1/7] gofmt 检查 =="
unformatted="$(gofmt -l internal/vclock cmd/vclockcheck cmd/store)"
if [ -n "${unformatted}" ]; then
  echo "以下文件未格式化，请先 gofmt -w："
  echo "${unformatted}"
  exit 1
fi
echo "gofmt clean"

echo "== [2/7] go vet =="
"${GO}" vet ./internal/vclock/... ./cmd/vclockcheck/... ./cmd/store/...

echo "== [3/7] vclock 验收测试（逐条口径，详细输出） =="
"${GO}" test -count=1 -v ./internal/vclock/ 2>&1 | tee "$ART/vclock_test.log"

echo "== [4/7] 竞态检测（-race，重复 3 轮） =="
"${GO}" test -race -count=3 ./internal/vclock/ 2>&1 | tee "$ART/vclock_race.log"

echo "== [5/7] 比较热路径基准（确认远低于 0.05ms，零分配） =="
"${GO}" test -run '^$' -bench 'BenchmarkCompare|BenchmarkHappensBefore|BenchmarkMetadataStoreIngest' \
  -benchmem -benchtime=200ms -count=1 ./internal/vclock/ 2>&1 | tee "$ART/vclock_bench.log"

echo "== [6/7] 全仓库构建与全量测试（41 个包，-count=1） =="
"${GO}" build ./...
"${GO}" test -count=1 ./... 2>&1 | tee "$ART/all_test.log"

echo "== [7/7] 独立验收驱动（300 事故 + DAG 差分 + 耗时 + VmHWM<=16MiB） =="
"${GO}" build -trimpath -ldflags="-s -w" -o "$ART/vclockcheck" ./cmd/vclockcheck
"$ART/vclockcheck" --out "$ROOT/artifacts/vclock-report.json" 2>&1 | tee "$ART/vclockcheck.log"

echo
echo "== 因果演示入口冒烟 =="
"${GO}" build -trimpath -ldflags="-s -w" -o "$ART/gostore" ./cmd/store
"$ART/gostore" causal-demo

echo
echo "Vclock acceptance gate PASSED：因果 100% 正确 / 300 条误判 0 / 比较 <0.05ms / 常驻 <16MiB / 并发向量一致 / 单写边界不退化"
echo "证据：artifacts/vclock-report.json、artifacts/verify/*.log"
