#!/usr/bin/env bash
# gostore 领导租约过期写分叉修复（internal/leaderlease + cmd/leasecheck）
# 一键验收，覆盖题面全部口径：
#   1) gofmt / go vet 静态检查；
#   2) 全仓库 go test ./...（含 42 个既有模块骨架测试与 leaderlease 新增测试，
#      其中内存子进程探针在非 race 下强制 8MiB 门）；
#   3) leaderlease 包 -race -count=2 竞态检测；
#   4) 构建精简验收驱动 cmd/leasecheck 并运行 9 道量化门禁：
#      旧基线 300+300 分叉复现、过期即拒 300、分叉=0 单链、检测<=100ms、
#      并发状态一致、恰好到期边界不退化、新领导任期栅栏、50 轮回放恒定、
#      干净探针进程 VmHWM<=8MiB；产出 reports/lease/accept.json 与 summary.json；
#   5) 仓库 CLI 冒烟：go run ./cmd/store lease（8s/300/300 现场演示，退出码即结论）；
#   6) 读取 summary.json，任一硬门失败则以非零码退出。
#
# 用法：bash scripts/lease_verify.sh
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
# 兼容不同安装位置的 Go（WSL 下可能在 /usr/local/go/bin 或发行版路径）。
export PATH="${PATH}:/usr/local/go/bin:/usr/lib/go-1.26/bin:/usr/lib/go/bin"

mkdir -p bin reports/lease

step() { printf '\n===== [%s] %s =====\n' "$1" "$2"; }

step 1/6 "Go 工具链"
go version
echo "GOMAXPROCS=${GOMAXPROCS:-$(nproc 2>/dev/null || echo unknown)}"
uptime 2>/dev/null || true

step 2/6 "gofmt 检查（交付包）"
unformatted="$(gofmt -l internal/leaderlease cmd/leasecheck cmd/store)"
if [ -n "$unformatted" ]; then
  echo "以下文件未 gofmt："
  echo "$unformatted"
  gofmt -d $unformatted || true
  exit 1
fi
echo "gofmt clean: internal/leaderlease cmd/leasecheck cmd/store"

step 3/6 "go vet"
go vet ./internal/leaderlease/... ./cmd/leasecheck/... ./cmd/store/...
echo "go vet clean"

step 4/6 "全仓库测试（make test 同口径，含内存探针门）"
go test -count=1 ./... 2>&1 | tee reports/lease/go-test-all.log

step 5/6 "leaderlease 竞态检测（重复 2 轮；内存探针文件在 -race 下按构建标签排除）"
go test -race -count=2 -timeout=240s ./internal/leaderlease/ 2>&1 | tee reports/lease/go-test-lease-race.log

step 6/6 "构建量化验收驱动 + CLI 演示 + 9 道门禁"
CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o bin/leasecheck ./cmd/leasecheck
echo "--- CLI 冒烟：go run ./cmd/store lease（题面事故口径现场演示）---"
go run ./cmd/store lease 2>&1 | tee reports/lease/store-lease-demo.log
echo "--- 量化门禁：./bin/leasecheck ---"
./bin/leasecheck -report reports/lease/accept.json 2>&1 | tee reports/lease/verify.log

printf '\n===== 门禁摘要（reports/lease/summary.json）=====\n'
python3 -I - <<'PY'
import json
import sys

with open("reports/lease/summary.json", encoding="utf-8") as f:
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
echo "LEASE_VERIFY_OK ✅ 全部验收通过，报告见 reports/lease/accept.json 与 summary.json"
