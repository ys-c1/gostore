#!/usr/bin/env bash
# gostore/internal/transfer 领导者转移事故一键验收。
#
# 覆盖题面全部验收口径：
#   1) gofmt / go vet 静态检查（全仓库，基线遗留的对齐问题一并格式化）；
#   2) 全仓库 go test ./...（含既有 TestTransfer 与全部模块骨架测试）；
#   3) internal/transfer 包 -v 验收测试（事故对照 30s/300/300/600、
#      2s 内转移、双写 0、请求失败 0、并发任期一致、自身边界、16MB 内存）；
#   4) go test -race 竞态检测（并发转移/观测/写风暴）；
#   5) 构建并运行 cmd/transferverify 量化门禁，产出
#      artifacts/transfer-report.json 与 reports/transfer/summary.json；
#   6) 现场演示 go run ./cmd/store transfer；
#   7) 读取 summary，任一硬门失败则以非零码退出。
#
# 用法：bash scripts/verify.sh
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
# 兼容不同安装位置的 Go（WSL 下 /usr/local/go/bin 或发行版包）。
export PATH="${PATH}:/usr/local/go/bin:/usr/lib/go-1.26/bin:/usr/lib/go/bin"

mkdir -p reports/transfer artifacts/verify

step() { printf '\n===== [%s] %s =====\n' "$1" "$2"; }

step 1/7 "Go 工具链"
go version
echo "GOMAXPROCS=${GOMAXPROCS:-$(nproc 2>/dev/null || echo unknown)}"

step 2/7 "gofmt 检查（全仓库）"
unformatted="$(gofmt -l .)"
if [ -n "$unformatted" ]; then
  echo "以下 Go 文件未 gofmt："
  echo "$unformatted"
  echo "请先执行：gofmt -w ."
  exit 1
fi
echo "gofmt clean: 全仓库"

step 3/7 "go vet"
go vet ./...
echo "go vet clean: 全仓库"

step 4/7 "全仓库测试 + transfer 包详细用例"
go test -count=1 ./... 2>&1 | tee reports/transfer/go-test-all.log
go test -count=1 -v ./internal/transfer/ 2>&1 | tee reports/transfer/go-test-transfer-v.log

step 5/7 "竞态检测（transfer 并发核心）"
if command -v gcc >/dev/null 2>&1; then
  CGO_ENABLED=1 go test -race -count=1 -timeout 300s ./internal/transfer/... 2>&1 | tee reports/transfer/go-test-race-transfer.log
  echo "race clean: internal/transfer"
else
  echo "[警告] 未找到 gcc，跳过 -race（验收环境为 WSL Ubuntu，通常自带 gcc）"
fi

step 6/7 "量化验收驱动 + 现场演示"
go build -trimpath -ldflags="-s -w" -o artifacts/verify/transferverify ./cmd/transferverify
./artifacts/verify/transferverify --out artifacts/transfer-report.json 2>&1 | tee reports/transfer/verify.log
# 完整机器可读报告同时放进 reports/（平台收尾提交会包含 reports/，
# 而 artifacts/ 按平台约定不入库），保证评审拿到的证据可复现。
cp artifacts/transfer-report.json reports/transfer/transfer-report.json
echo "--- CLI 演示：go run ./cmd/store transfer（30s/300/300/600 vs <2s/0/0/0 口径）---"
go run ./cmd/store transfer 2>&1 | tee reports/transfer/demo.log

step 7/7 "门禁摘要（reports/transfer/summary.json）"
python3 -I - <<'PY'
import json
import sys

with open("artifacts/transfer-report.json", encoding="utf-8") as f:
    report = json.load(f)

gates = {c["id"]: {"pass": c["pass"], "name": c["name"], "detail": c.get("detail", "")}
         for c in report["checks"]}
summary = {
    "uid": report["uid"],
    "overall_pass": report["pass"],
    "gates": gates,
    "legacy": report.get("legacy"),
    "incident": report.get("incident"),
    "boundary": report.get("boundary"),
    "concurrent": report.get("concurrent"),
    "decisionLatency": report.get("decisionLatency"),
    "memory": report["memory"],
}
with open("reports/transfer/summary.json", "w", encoding="utf-8") as f:
    json.dump(summary, f, ensure_ascii=False, indent=2)

print(f"overall_pass = {summary['overall_pass']}")
for c in report["checks"]:
    mark = "PASS" if c["pass"] else "FAIL"
    print(f"  [{mark}] {c['id']} — {c['name']}")

mem = report["memory"]
print(f"  memory: VmRSS={mem['rssBytes']/1048576:.2f}MiB "
      f"VmHWM={mem['hwmBytes']/1048576:.2f}MiB limit={mem['limitBytes']/1048576:.0f}MiB")
inc = report.get("incident") or {}
print(f"  incident: transferElapsedMs={inc.get('transferElapsedMs')} "
      f"clientFailures={inc.get('clientFailures')} dualClean={inc.get('dualClean')} "
      f"absorbed={inc.get('absorbedAttempts')} recordsIntact={inc.get('recordsIntact')}")
con = report.get("concurrent") or {}
print(f"  concurrent: calls={con.get('transferCalls')} completed={con.get('completedHandoffs')} "
      f"termConflicts={ (con.get('observerMismatches') or 0) + (con.get('pairNotInChain') or 0) } "
      f"finalMatch={con.get('observerFinalMatch')} converged={con.get('nodesConverged')} "
      f"clientFailures={con.get('clientFailures')} maxMs={(con.get('maxTransferElapsedNs') or 0)/1e6:.2f}")
b = report.get("boundary") or {}
print(f"  self-boundary: sentinel={b.get('directSentinel')} stress={b.get('stressSentinel')}/{b.get('stressCalls')} "
      f"chainLen={b.get('chainLen')} fast={b.get('fastWithinDeadline')}")

if not summary["overall_pass"]:
    sys.exit(1)
PY

echo
echo "scripts/verify.sh 全部验收通过 ✅ 报告：artifacts/transfer-report.json、reports/transfer/summary.json"
