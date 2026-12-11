#!/usr/bin/env bash
# crashrec 崩溃恢复验收一键脚本：
#   gofmt 检查 -> vet -> 全仓库测试 -> crashrec 竞态测试 -> 量化门禁程序
# 任一步失败立即退出非零；量化门禁输出 reports/crashrec/accept.json。
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

echo "== [1/5] gofmt =="
unformatted="$(gofmt -l internal/crashrec cmd/crashrecverify)"
if [ -n "$unformatted" ]; then
  echo "以下文件未格式化，请先 gofmt -w："
  echo "$unformatted"
  exit 1
fi
echo "gofmt: clean"

echo "== [2/5] go vet =="
go vet ./internal/crashrec/... ./cmd/crashrecverify/

echo "== [3/5] go test -count=1 ./... =="
go test -count=1 ./...

echo "== [4/5] go test -race -count=1 ./internal/crashrec =="
go test -race -count=1 ./internal/crashrec/

echo "== [5/5] 量化验收门禁（2s / 16MiB / 并发一致 / 全未提交边界） =="
mkdir -p bin reports/crashrec
go build -trimpath -o bin/crashrecverify ./cmd/crashrecverify
./bin/crashrecverify -report reports/crashrec/accept.json

echo
echo "ALL CRASHREC ACCEPTANCE GATES PASSED"
