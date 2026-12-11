#!/usr/bin/env bash
# gostore/internal/pipe 批量管道一键验收。
#
# 覆盖题面全部验收口径：
#   1) gofmt / go vet 静态检查；
#   2) 全仓库 go test ./...（含既有 TestPipe 与各模块骨架测试）；
#   3) internal/pipe 竞态检测 + 全部测试（含 TestAcceptance_Gate1..6）；
#   4) 构建并运行 cmd/pipeverify 量化门禁（8000/300 事故复现、批上限、
#      下游零超时、≥5 万条/秒、RSS ≤ 32MiB、并发批大小一致、子上限边界），
#      产出 reports/pipe/accept.json 与 summary.json；
#   5) 读取 summary.json，任一硬门失败则以非零码退出。
#
# 用法：bash scripts/verify.sh
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
# 兼容不同安装位置的 Go（WSL 下 /usr/bin/go 通常已在 PATH）。
export PATH="${PATH}:/usr/local/go/bin:/usr/lib/go-1.26/bin:/usr/lib/go/bin"

mkdir -p bin reports/pipe

step() { printf '\n===== [%s] %s =====\n' "$1" "$2"; }

step 1/5 "Go 工具链"
go version
echo "GOMAXPROCS=${GOMAXPROCS:-$(nproc 2>/dev/null || echo unknown)}"

step 2/5 "gofmt 检查（交付包）"
unformatted="$(gofmt -l internal/pipe cmd/pipeverify)"
if [ -n "$unformatted" ]; then
  echo "以下文件未 gofmt："
  echo "$unformatted"
  gofmt -d $unformatted || true
  exit 1
fi
echo "gofmt clean: internal/pipe cmd/pipeverify"

step 3/5 "go vet"
go vet ./internal/pipe/... ./cmd/pipeverify/
echo "go vet clean"

step 4/5 "全仓库测试 + pipe 竞态/验收测试"
go test -count=1 ./... 2>&1 | tee reports/pipe/go-test-all.log
go test -race -count=1 -v -timeout 180s ./internal/pipe/ 2>&1 | tee reports/pipe/go-test-pipe-race.log

step 5/5 "量化验收 cmd/pipeverify"
go build -trimpath -o bin/pipeverify ./cmd/pipeverify
echo "--- CLI 冒烟：go run ./cmd/store pipe（8000 事故口径现场演示）---"
go run ./cmd/store pipe
./bin/pipeverify -report reports/pipe/accept.json 2>&1 | tee reports/pipe/verify.log

printf '\n===== 门禁摘要（reports/pipe/summary.json）=====\n'
python3 -I - <<'PY'
import json
import sys

with open("reports/pipe/summary.json", encoding="utf-8") as f:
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
echo "scripts/verify.sh 全部验收通过 ✅ 报告：reports/pipe/accept.json"
