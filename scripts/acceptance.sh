#!/usr/bin/env bash
# 旁听节点不计票修复 —— 一键验收。
#
# 覆盖题面全部验收口径：
#   1) gofmt / go vet 静态检查；
#   2) 全仓库 go test ./...（42+ 个既有模块骨架测试 + 修正后的 witness 测试
#      + witnesscluster 事故回放测试）；
#   3) 计票核心与磁盘事故集群的竞态检测（重复 2 轮）；
#   4) 构建精简验收驱动 cmd/witnesscheck 并运行 7 道量化门禁：
#      票数只按数据成员算、300 写事故零丢失、计票 <=0.05ms、常驻 <=8MiB、
#      并发计票观测一致、旁听叠加的过半边界不退化、旧口径复现 300 丢失对照；
#      产出 reports/witness/accept.json 与 summary.json；
#   5) 仓库自带 CLI 冒烟：go run ./cmd/store witness（300 条事故现场演示）；
#   6) 证据同步到 artifacts/verify（作业平台收集 artifacts/）；
#   7) 读取 summary.json，任一硬门失败则以非零码退出。
#
# 用法：bash scripts/acceptance.sh
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
# 兼容不同安装位置的 Go（WSL 下可能在 /usr/local/go/bin、/usr/lib/go/bin 或 PATH）。
export PATH="${PATH}:/usr/local/go/bin:/usr/lib/go-1.26/bin:/usr/lib/go/bin"

mkdir -p bin reports/witness artifacts/verify

step() { printf '\n===== [%s] %s =====\n' "$1" "$2"; }

step 1/8 "Go 工具链"
go version
echo "GOMAXPROCS=${GOMAXPROCS:-$(nproc 2>/dev/null || echo unknown)}"
uptime 2>/dev/null || true

step 2/8 "gofmt 检查（交付包）"
unformatted="$(gofmt -l internal/witness internal/witnesscluster internal/witnesscheck cmd/witnesscheck cmd/store)"
if [ -n "$unformatted" ]; then
  echo "以下文件未 gofmt："
  echo "$unformatted"
  gofmt -d $unformatted || true
  exit 1
fi
echo "gofmt clean: witness / witnesscluster / witnesscheck / witnesscheck-cmd / store"

step 3/8 "go vet"
go vet ./internal/witness/... ./internal/witnesscluster/... ./internal/witnesscheck/... ./cmd/witnesscheck/... ./cmd/store/...
echo "go vet clean"

step 4/8 "全仓库测试（make test 同口径）"
go test -count=1 ./... 2>&1 | tee reports/witness/go-test-all.log

step 5/8 "计票核心 + 事故集群竞态检测（重复 2 轮）"
go test -race -count=2 -timeout 240s ./internal/witness/ ./internal/witnesscluster/ 2>&1 | tee reports/witness/go-test-race-core.log

step 6/8 "计票微基准（ns/op 与分配，0.05ms 预算的直接成本证据）"
go test -run='^$' -bench='BenchmarkCount' -benchmem -count=3 ./internal/witness/ 2>&1 | tee reports/witness/go-bench.log

step 7/8 "CLI 事故现场冒烟（300 条，真实 WAL/fsync）"
go run ./cmd/store witness 2>&1 | tee reports/witness/demo.log

step 8/8 "构建并运行量化验收驱动（RSS 口径为精简二进制峰值常驻）"
go build -trimpath -ldflags="-s -w" -o bin/witnesscheck ./cmd/witnesscheck
./bin/witnesscheck -out reports/witness/accept.json 2>&1 | tee reports/witness/verify.log

# 同步证据到作业平台收集的 artifacts/ 目录。
cp -f reports/witness/accept.json artifacts/witness-accept.json
cp -f reports/witness/summary.json artifacts/witness-summary.json
cp -f reports/witness/go-test-all.log reports/witness/go-test-race-core.log reports/witness/go-bench.log reports/witness/demo.log reports/witness/verify.log artifacts/verify/ 2>/dev/null || true

printf '\n===== 门禁摘要（reports/witness/summary.json）=====\n'
python3 -I - <<'PY'
import json
import sys

with open("reports/witness/summary.json", encoding="utf-8") as f:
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
echo "scripts/acceptance.sh 全部验收通过 ✅ 报告：reports/witness/accept.json"
