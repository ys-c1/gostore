#!/usr/bin/env bash
# gostore/internal/verify 块校验模块一键验收。
#
# 覆盖题面全部验收口径（固定场景：64 个 4KiB 块 + 1 个零校验空块，
# 注入 8 处损坏；旧行为模型复现“3 处上报、5 处读出错误内容”）：
#   1) gofmt / go vet 静态检查；
#   2) 全仓库 go test ./...（含 40+ 骨架模块的既有测试）；
#   3) internal/verify 竞态检测与全部验收测试（-race）；
#   4) 基准（单块 4KiB / 整场景）；
#   5) cmd/store verify 现场演示 + cmd/verifycheck 量化门禁，
#      产出 reports/verify/accept.json 与 summary.json；
#   6) 读取 summary.json，任一硬门失败则以非零码退出。
#
# 用法：bash scripts/verify_verify.sh
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
# 兼容不同安装位置的 Go。
export PATH="${PATH}:/usr/local/go/bin:/usr/lib/go-1.26/bin:/usr/lib/go/bin"

OUT="reports/verify"
mkdir -p "$OUT" bin

step() { printf '\n===== [%s] %s =====\n' "$1" "$2"; }

step 1/6 "Go 工具链"
go version
echo "GOMAXPROCS=${GOMAXPROCS:-$(nproc 2>/dev/null || echo unknown)}"

step 2/6 "gofmt 检查（交付包）"
unformatted="$(gofmt -l internal/verify cmd/verifycheck cmd/store)"
if [ -n "$unformatted" ]; then
  echo "以下文件未 gofmt："
  echo "$unformatted"
  gofmt -d $unformatted || true
  exit 1
fi
echo "gofmt clean: internal/verify cmd/verifycheck cmd/store"

step 3/6 "go vet"
go vet ./internal/verify/... ./cmd/verifycheck/... ./cmd/store/...
echo "go vet clean"

step 4/6 "全仓库测试"
go test -count=1 ./... 2>&1 | tee "$OUT/go-test-all.log"

step 5/6 "verify 竞态/验收测试与基准"
go test -race -count=1 -timeout 180s ./internal/verify/ 2>&1 | tee "$OUT/go-test-verify-race.log"
go test -bench='Benchmark' -run='^$' -benchtime=200ms -count=1 ./internal/verify/ 2>&1 | tee "$OUT/go-bench.log"

step 6/6 "量化验收 cmd/verifycheck + store 演示"
go build -trimpath -o bin/verifycheck ./cmd/verifycheck
echo "--- CLI 冒烟：go run ./cmd/store verify（8/3/5 事故口径现场演示）---"
go run ./cmd/store verify 2>&1 | tee "$OUT/store-verify-demo.log"
echo "--- 量化门禁程序 ---"
./bin/verifycheck -report "$OUT/accept.json" -summary "$OUT/summary.json" 2>&1 | tee "$OUT/verify.log"

printf '\n===== 门禁摘要（%s/summary.json）=====\n' "$OUT"
python3 -I - <<'PY'
import json
import sys

with open("reports/verify/summary.json", encoding="utf-8") as f:
    summary = json.load(f)

print(f"overall_pass = {summary['overall_pass']}")
for name, gate in summary["gates"].items():
    mark = "PASS" if gate.get("pass") else "FAIL"
    print(f"  [{mark}] {name}")
    print(f"         gate : {gate.get('gate', '')}")
    print(f"         actual: {gate.get('actual', '')}")

if not summary.get("overall_pass"):
    sys.exit(1)
PY

echo
echo "scripts/verify_verify.sh 全部验收通过 ✅ 报告：$OUT/accept.json"
echo "VERIFY_VERIFY_OK"
