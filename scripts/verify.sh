#!/usr/bin/env bash
# gostore/internal/oplog 断号回放一键验收。
#
# 覆盖题面全部验收口径：
#   1) gofmt / go vet 静态检查；
#   2) 全仓库 go test ./...（含既有 TestOplog 与全部 41 个模块骨架测试）；
#   3) 全仓库 go test -race ./... 与 oplog 包 -v 验收测试（Gate1..6）；
#   4) 构建并运行 cmd/oplogverify 量化门禁（14 断号/300 错版本事故复现、
#      断号停止、错版本 0、回放 <2s、RSS <=32MiB、并发序号一致、
#      单条日志边界），产出 reports/oplog/accept.json 与 summary.json；
#   5) 现场演示 go run ./cmd/store oplog；
#   6) 读取 summary.json，任一硬门失败则以非零码退出。
#
# 用法：bash scripts/verify.sh
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
# 兼容不同安装位置的 Go（WSL 下 /usr/bin/go 通常已在 PATH）。
export PATH="${PATH}:/usr/local/go/bin:/usr/lib/go-1.26/bin:/usr/lib/go/bin"

mkdir -p bin reports/oplog

step() { printf '\n===== [%s] %s =====\n' "$1" "$2"; }

step 1/6 "Go 工具链"
go version
echo "GOMAXPROCS=${GOMAXPROCS:-$(nproc 2>/dev/null || echo unknown)}"

step 2/6 "gofmt 检查（交付包）"
unformatted="$(gofmt -l internal/oplog cmd/oplogverify cmd/store)"
if [ -n "$unformatted" ]; then
  echo "以下文件未 gofmt："
  echo "$unformatted"
  gofmt -d $unformatted || true
  exit 1
fi
echo "gofmt clean: internal/oplog cmd/oplogverify cmd/store"

step 3/6 "go vet"
go vet ./internal/oplog/... ./cmd/oplogverify/ ./cmd/store/
echo "go vet clean"

step 4/6 "全仓库测试 + 竞态检测"
go test -count=1 ./... 2>&1 | tee reports/oplog/go-test-all.log
go test -race -count=1 -timeout 300s ./... 2>&1 | tee reports/oplog/go-test-race-all.log
go test -race -count=1 -v -timeout 180s ./internal/oplog/ 2>&1 | tee reports/oplog/go-test-oplog-race.log

step 5/6 "量化验收 cmd/oplogverify + 现场演示"
go build -trimpath -o bin/oplogverify ./cmd/oplogverify
echo "--- CLI 演示：go run ./cmd/store oplog（14 断号/300 错版本事故口径）---"
go run ./cmd/store oplog 2>&1 | tee reports/oplog/demo.log
./bin/oplogverify -report reports/oplog/accept.json 2>&1 | tee reports/oplog/verify.log

step 6/6 "门禁摘要（reports/oplog/summary.json）"
python3 -I - <<'PY'
import json
import sys

with open("reports/oplog/summary.json", encoding="utf-8") as f:
    summary = json.load(f)

print(f"overall_pass = {summary['overall_pass']}")
for name, gate in summary["gates"].items():
    mark = "PASS" if gate.get("pass") else "FAIL"
    print(f"  [{mark}] {name}")
    print(f"         gate: {gate.get('gate', '')}")
    print(f"         actual: {gate.get('actual', '')}")

if not summary.get("overall_pass"):
    sys.exit(1)
PY

echo
echo "scripts/verify.sh 全部验收通过 ✅ 报告：reports/oplog/accept.json"
