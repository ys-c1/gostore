#!/usr/bin/env bash
# 块级分层对账验收一键脚本。
#
# 用法：
#   bash scripts/verify_reconcile.sh accept   # 默认：全量单测 + race + 128MiB 验收驱动
#   bash scripts/verify_reconcile.sh full     # 额外/改为真实 2×60GiB 全尺度验收（数分钟）
#
# 证据输出：
#   reports/reconcile/{accept,full}-report.json   结构化门限报告（入库）
#   reports/reconcile/{accept,full}-run.log       驱动中文摘要
#   reports/reconcile/go-test-all.log             全量 go test
#   reports/reconcile/go-test-race-reconcile.log  reconcile 包 -race
#   artifacts/reconcile/                          精简构建的驱动与报告副本
set -euo pipefail

MODE="${1:-accept}"
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

REPORT_DIR="$ROOT/reports/reconcile"
ART_DIR="$ROOT/artifacts/reconcile"
mkdir -p "$REPORT_DIR" "$ART_DIR"

echo "== [1/6] gofmt =="
gofmt -w cmd internal/reconcile
UNFORMATTED="$(gofmt -l cmd internal/reconcile || true)"
if [ -n "$UNFORMATTED" ]; then
  echo "gofmt 未格式化: $UNFORMATTED"
  exit 1
fi

echo "== [2/6] go vet ./... =="
go vet ./... 2>&1 | tee "$REPORT_DIR/go-vet.log"

echo "== [3/6] go test -count=1 ./... =="
go test -count=1 ./... 2>&1 | tee "$REPORT_DIR/go-test-all.log"

echo "== [4/6] go test -race -count=1 ./internal/reconcile/... =="
go test -race -count=1 ./internal/reconcile/... 2>&1 | tee "$REPORT_DIR/go-test-race-reconcile.log"

echo "== [5/6] 构建精简验收驱动 =="
go build -trimpath -ldflags="-s -w" -o "$ART_DIR/reconcheck" ./cmd/reconcheck
ls -la "$ART_DIR/reconcheck"

if [ "$MODE" = "full" ]; then
  PROFILE="full"
else
  PROFILE="accept"
fi

echo "== [6/6] 运行验收驱动 profile=$PROFILE =="
"$ART_DIR/reconcheck" --profile "$PROFILE" \
  --out "$REPORT_DIR/$PROFILE-report.json" 2>&1 | tee "$REPORT_DIR/$PROFILE-run.log"

cp "$REPORT_DIR/$PROFILE-report.json" "$ART_DIR/$PROFILE-report.json"

echo
echo "验收完成：$REPORT_DIR/$PROFILE-report.json"
python3 -I - "$REPORT_DIR/$PROFILE-report.json" <<'PY'
import json, sys
with open(sys.argv[1], encoding="utf-8") as f:
    r = json.load(f)
print("overall pass:", r.get("pass"))
for g in r.get("gates", []):
    print(("PASS" if g["pass"] else "FAIL"), g["name"], "value=", g["value"], "limit=", g["limit"], g.get("unit", ""))
sys.exit(0 if r.get("pass") else 1)
PY
