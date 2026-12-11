#!/usr/bin/env bash
# internal/hint 提示补送一键验收。
#
# 覆盖题面全部验收口径：
#   1) gofmt / go vet 静态检查；
#   2) 全仓库 go test ./...（含既有 TestHint 与各模块骨架测试）；
#   3) internal/hint 竞态检测 + 全部测试（含事故复现与边界/并发/内存门禁）；
#   4) 构建并运行 cmd/hintverify 量化门禁（1200 条零丢失、≤10s、VmHWM ≤32MB、
#      并发观测一致、恰好到期边界、朴素实现复现 1200 条丢失），
#      产出 reports/hint/accept.json；
#   5) 读取 accept.json，任一硬门失败则以非零码退出。
#
# 用法：bash reports/hint/verify.sh
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$ROOT"
export PATH="${PATH}:/usr/local/go/bin:/usr/lib/go-1.26/bin:/usr/lib/go/bin"

mkdir -p reports/hint/logs bin

step() { printf '\n===== [%s] %s =====\n' "$1" "$2"; }

step 1/5 "Go 工具链"
go version
echo "GOMAXPROCS=${GOMAXPROCS:-$(nproc 2>/dev/null || echo unknown)}"

step 2/5 "gofmt 检查"
unformatted="$(gofmt -l internal/hint cmd/hintverify)"
if [ -n "$unformatted" ]; then
  echo "以下文件未 gofmt："
  echo "$unformatted"
  gofmt -d $unformatted || true
  exit 1
fi
echo "gofmt clean: internal/hint cmd/hintverify"

step 3/5 "go vet"
go vet ./internal/hint/... ./cmd/hintverify/ 2>&1 | tee reports/hint/logs/01-vet.log

step 4/5 "全仓库测试"
go test ./... 2>&1 | tee reports/hint/logs/02-go-test-all.log

step 5/5 "hint 竞态测试 + 量化验收"
go test -race -count=1 ./internal/hint/ 2>&1 | tee reports/hint/logs/03-race.log
go build -o bin/hintverify ./cmd/hintverify
./bin/hintverify -out reports/hint/accept.json 2>&1 | tee reports/hint/logs/04-acceptance.log

pass="$(python3 - <<'PY'
import json
d = json.load(open("reports/hint/accept.json"))
print("true" if d.get("pass") else "false")
PY
)"
if [ "$pass" != "true" ]; then
  echo "验收未通过，详见 reports/hint/accept.json"
  exit 1
fi
echo
echo "===== 全部验收通过 ====="
