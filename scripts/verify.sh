#!/usr/bin/env bash
# 分片分裂验收一键门禁：格式 -> vet -> 编译 -> 全量测试 -> split 包 race -> 量化验收程序。
# 所有日志与 JSON 证据落在 reports/split/（该目录会随平台提交进入交付分支）。
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

# 兼容 Go 安装在 /usr/local/go 或系统路径的环境。
for d in /usr/local/go/bin /usr/lib/go/bin /usr/lib/go-1.21/bin; do
  if [ -x "$d/go" ]; then
    export PATH="$d:$PATH"
  fi
done
command -v go >/dev/null 2>&1 || { echo "verify: 找不到 go 工具链" >&2; exit 127; }

REPORT_DIR="reports/split"
mkdir -p "$REPORT_DIR" artifacts

echo "== [1/6] go version =="
go version

echo "== [2/6] gofmt 检查（本任务交付包 internal/split 与 cmd/splitverify） =="
unformatted="$(gofmt -l internal/split cmd/splitverify)"
if [ -n "$unformatted" ]; then
  echo "verify: 以下文件未通过 gofmt：" >&2
  echo "$unformatted" >&2
  exit 1
fi
echo "gofmt clean"

echo "== [3/6] go vet ./... =="
go vet ./... 2>&1 | tee "$REPORT_DIR/go-vet.log"

echo "== [4/6] go build ./... =="
go build ./...

echo "== [5/6] go test -count=1 ./... =="
go test -count=1 ./... 2>&1 | tee "$REPORT_DIR/go-test-all.log"

echo "== [6/6] race 测试（internal/split）+ 量化验收门禁 =="
go test -race -count=1 ./internal/split/ 2>&1 | tee "$REPORT_DIR/go-test-race-split.log"
go run ./cmd/splitverify -out "$REPORT_DIR/split-report.json" 2>&1 | tee "$REPORT_DIR/split-verify.log"
cp "$REPORT_DIR/split-report.json" artifacts/split-report.json

echo
echo "ALL SPLIT VERIFY STEPS PASSED —— 证据：$REPORT_DIR/split-report.json"
