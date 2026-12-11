#!/usr/bin/env bash
# 3→5 扩节点联合共识切流修复 —— 一键验收。
#
# 覆盖题面全部验收口径：
#   1) gofmt / go vet 静态检查；
#   2) 全仓库 go test ./...（41 个既有模块骨架测试 + member 联合共识
#      状态机/边界/并发测试 + jointcluster 300 写事故回放 + membercheck 门禁）；
#   3) 核心三包竞态检测（-race -count=2：并发计票、并发变更、快照观测）；
#   4) 联合计票微基准（ns/op 与分配证据）；
#   5) CLI 事故现场冒烟：go run ./cmd/store member（旧逻辑 300 丢失 vs
#      联合闸门 0 丢失、≤2s）；
#   6) 构建精简验收驱动 cmd/memberverify 并运行 8 道量化门禁：
#      联合两套多数派、旧闸门复现 300 丢失、修复零丢失、变更 ≤2s、
#      并发票数一致、成员数不变边界不退化、计票延迟、常驻 ≤16MiB；
#      产出 reports/member/accept.json 与 summary.json；
#   7) 证据同步到作业平台收集的 artifacts/（member-accept.json、
#      member-summary.json、artifacts/verify/*.log）；
#   8) 读取 summary.json，任一硬门失败则以非零码退出。
#
# 用法：bash scripts/acceptance.sh
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
# 兼容不同安装位置的 Go（WSL 下可能在 /usr/local/go/bin、/usr/lib/go/bin 或 PATH）。
export PATH="${PATH}:/usr/local/go/bin:/usr/lib/go-1.26/bin:/usr/lib/go/bin"

mkdir -p bin reports/member artifacts/verify

step() { printf '\n===== [%s] %s =====\n' "$1" "$2"; }

step 1/8 "Go 工具链"
go version
echo "GOMAXPROCS=${GOMAXPROCS:-$(nproc 2>/dev/null || echo unknown)}"
uptime 2>/dev/null || true

step 2/8 "gofmt 检查（交付包）"
unformatted="$(gofmt -l internal/member internal/jointcluster internal/membercheck cmd/memberverify cmd/store)"
if [ -n "$unformatted" ]; then
  echo "以下文件未 gofmt："
  echo "$unformatted"
  gofmt -d $unformatted || true
  exit 1
fi
echo "gofmt clean: member / jointcluster / membercheck / memberverify / store"

step 3/8 "go vet"
go vet ./internal/member/... ./internal/jointcluster/... ./internal/membercheck/... ./cmd/memberverify/... ./cmd/store/...
echo "go vet clean"

step 4/8 "全仓库测试（make test 同口径）"
go test -count=1 ./... 2>&1 | tee reports/member/go-test-all.log

step 5/8 "联合共识核心 + 事故集群 + 门禁包竞态检测（重复 2 轮）"
go test -race -count=2 -timeout 300s \
  ./internal/member/ ./internal/jointcluster/ ./internal/membercheck/ \
  2>&1 | tee reports/member/go-test-race-core.log

step 6/8 "联合计票微基准（ns/op、B/op 成本证据）"
go test -run='^$' -bench='BenchmarkCountJoint' -benchmem -count=2 ./internal/member/ \
  2>&1 | tee reports/member/go-bench.log

step 7/8 "CLI 事故现场冒烟（300 条：旧闸门丢失对照 + 联合闸门零丢失）"
go run ./cmd/store member 2>&1 | tee reports/member/demo.log

step 8/8 "构建并运行量化验收驱动（RSS 口径为精简二进制峰值常驻）"
go build -trimpath -ldflags="-s -w" -o bin/memberverify ./cmd/memberverify
./bin/memberverify -writes 300 -slow-ms 40 -deadline-ms 2000 -mem-mib 16 \
  -out reports/member/accept.json 2>&1 | tee reports/member/verify.log

# 同步证据到作业平台收集的 artifacts/ 目录。
cp -f reports/member/accept.json artifacts/member-accept.json
cp -f reports/member/summary.json artifacts/member-summary.json
cp -f reports/member/go-test-all.log reports/member/go-test-race-core.log \
  reports/member/go-bench.log reports/member/demo.log reports/member/verify.log \
  artifacts/verify/ 2>/dev/null || true

printf '\n===== 门禁摘要（reports/member/summary.json）=====\n'
python3 -I - <<'PY'
import json
import sys

with open("reports/member/summary.json", encoding="utf-8") as f:
    summary = json.load(f)

print(f"overall_pass = {summary['overall_pass']}")
for name in summary.get("gateOrder", []):
    gate = summary["gates"][name]
    mark = "PASS" if gate.get("pass") else "FAIL"
    print(f"  [{mark}] {name}")
    print(f"         gate: {gate.get('gate', '')}")
    print(f"         actual: {gate.get('actual', '')}")

if not summary.get("overall_pass"):
    sys.exit(1)
PY

echo
echo "scripts/acceptance.sh 全部验收通过 ✅ 报告：reports/member/accept.json"
