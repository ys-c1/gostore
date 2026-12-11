#!/usr/bin/env bash
# gostore 日志匹配任期不符事故（internal/logmatch + cmd/logmatchcheck + cmd/store logmatch）
# 一键验收，覆盖题面全部六条口径：
#   1) gofmt / go vet 静态检查；
#   2) 全仓库 go test ./...（42+ 既有骨架包与新增 logmatch 验收测试）；
#   3) internal/logmatch 的 -race -count=1 竞态检测；
#   4) 匹配检查基准（CheckAnchor 约 30ns/op、零分配，门禁 p99 <= 100µs 由量化驱动判定）；
#   5) 构建精简验收驱动 bin/logmatchcheck 与演示二进制 bin/store；
#   6) 事故现场演示 `gostore logmatch`（旧基线 300 覆盖 vs 修复零覆盖，退出码即结论）；
#   7) 运行 8 道量化门禁并写 reports/logmatch/accept.json 与 summary.json；
#   8) 读取 summary.json，任一硬门失败则以非零码退出。
#
# 用法：bash scripts/verify_logmatch.sh
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
# 兼容不同安装位置的 Go（WSL 下可能在 /usr/local/go/bin 或发行版路径）。
export PATH="${PATH}:/usr/local/go/bin:/usr/lib/go-1.26/bin:/usr/lib/go/bin"

mkdir -p bin reports/logmatch

step() { printf '\n===== [%s] %s =====\n' "$1" "$2"; }

step 1/8 "Go 工具链"
go version
echo "GOMAXPROCS=${GOMAXPROCS:-$(nproc 2>/dev/null || echo unknown)}"
uptime 2>/dev/null || true

step 2/8 "gofmt 检查（交付包）"
unformatted="$(gofmt -l internal/logmatch cmd/logmatchcheck cmd/store)"
if [ -n "$unformatted" ]; then
  echo "以下文件未 gofmt："
  echo "$unformatted"
  gofmt -d $unformatted || true
  exit 1
fi
echo "gofmt clean: internal/logmatch cmd/logmatchcheck cmd/store"

step 3/8 "go vet（全仓库）"
go vet ./...
echo "go vet clean"

step 4/8 "全仓库测试（make test 同口径）"
go test -count=1 ./... 2>&1 | tee reports/logmatch/go-test-all.log

step 5/8 "logmatch 核心竞态检测 + 验收用例逐条输出"
go test -race -count=1 -timeout 240s ./internal/logmatch/ 2>&1 | tee reports/logmatch/go-test-race.log
go test -count=1 -v -run 'TestAcceptance' ./internal/logmatch/ 2>&1 | tee reports/logmatch/go-test-acceptance.log

step 6/8 "匹配检查基准（200ms）"
go test -bench='Benchmark' -run='^$' -benchtime=200ms ./internal/logmatch/ 2>&1 | tee reports/logmatch/go-bench.log

step 7/8 "构建精简二进制 + 事故现场演示"
go build -trimpath -ldflags="-s -w" -o bin/store ./cmd/store
go build -trimpath -ldflags="-s -w" -o bin/logmatchcheck ./cmd/logmatchcheck
ls -lh bin/store bin/logmatchcheck
./bin/store logmatch 2>&1 | tee reports/logmatch/store-logmatch-demo.log

step 8/8 "8 道量化门禁（VmHWM 口径为精简二进制峰值常驻）"
./bin/logmatchcheck -report reports/logmatch/accept.json 2>&1 | tee reports/logmatch/verify.log

printf '\n===== 门禁摘要（reports/logmatch/summary.json）=====\n'
python3 -I - <<'PY'
import json
import sys

with open("reports/logmatch/summary.json", encoding="utf-8") as f:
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
echo "scripts/verify_logmatch.sh 全部验收通过 ✅ 报告：reports/logmatch/accept.json"
echo "LOGMATCH_VERIFY_OK"
