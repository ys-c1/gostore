#!/usr/bin/env bash
# gostore 多数派落盘提交（internal/commit + internal/duracluster + cmd/commitcheck）
# 一键验收。
#
# 覆盖题面全部验收口径：
#   1) gofmt / go vet 静态检查；
#   2) 全仓库 go test ./...（含 42 个既有模块骨架测试与修正后的 commit 测试）；
#   3) 提交判定核心与磁盘复制集群的竞态检测；
#   4) 构建精简验收驱动 cmd/commitcheck 并运行 8 道量化门禁：
#      多数派落盘才提交、事故回放零丢失、判定 <=5ms、常驻 <=16MiB、
#      并发索引一致、恰好过半边界不退化、旧门槛事故基线复现、任意双副本故障；
#      产出 reports/commit/accept.json 与 summary.json；
#   5) 仓库自带 CLI 冒烟：go run ./cmd/store commit（1200 条事故口径现场演示）；
#   6) 读取 summary.json，任一硬门失败则以非零码退出。
#
# 用法：bash scripts/verify.sh
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
# 兼容不同安装位置的 Go（WSL 下可能在 /usr/local/go/bin 或发行版路径）。
export PATH="${PATH}:/usr/local/go/bin:/usr/lib/go-1.26/bin:/usr/lib/go/bin"

mkdir -p bin reports/commit

step() { printf '\n===== [%s] %s =====\n' "$1" "$2"; }

step 1/6 "Go 工具链"
go version
echo "GOMAXPROCS=${GOMAXPROCS:-$(nproc 2>/dev/null || echo unknown)}"
uptime 2>/dev/null || true

step 2/6 "gofmt 检查（交付包）"
unformatted="$(gofmt -l internal/commit internal/duracluster cmd/commitcheck cmd/store)"
if [ -n "$unformatted" ]; then
  echo "以下文件未 gofmt："
  echo "$unformatted"
  gofmt -d $unformatted || true
  exit 1
fi
echo "gofmt clean: internal/commit internal/duracluster cmd/commitcheck cmd/store"

step 3/6 "go vet"
go vet ./internal/commit/... ./internal/duracluster/... ./cmd/commitcheck/... ./cmd/store/...
echo "go vet clean"

step 4/6 "全仓库测试（make test 同口径）"
go test -count=1 ./... 2>&1 | tee reports/commit/go-test-all.log

step 5/6 "核心判定 + 磁盘复制集群竞态检测（重复 2 轮）"
go test -race -count=2 -timeout 240s ./internal/commit/ ./internal/duracluster/ 2>&1 | tee reports/commit/go-test-core-race.log

step 6/6 "构建并运行量化验收驱动（RSS 口径为精简二进制峰值常驻）"
go build -trimpath -ldflags="-s -w" -o bin/commitcheck ./cmd/commitcheck
echo "--- CLI 冒烟：go run ./cmd/store commit（1200 条事故口径现场演示）---"
go run ./cmd/store commit
./bin/commitcheck -report reports/commit/accept.json 2>&1 | tee reports/commit/verify.log

printf '\n===== 门禁摘要（reports/commit/summary.json）=====\n'
python3 -I - <<'PY'
import json
import sys

with open("reports/commit/summary.json", encoding="utf-8") as f:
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
echo "scripts/verify.sh 全部验收通过 ✅ 报告：reports/commit/accept.json"
