#!/usr/bin/env bash
# gostore/internal/failover 节点故障切换事故一键验收。
#
# 覆盖题面全部验收口径：
#   1) gofmt / go vet 静态检查；
#   2) 全仓库 go test ./...（含既有 TestFailover 与全部模块骨架测试）；
#   3) internal/failover 包 -v 验收测试（事故对照 10s/1200/5、
#      3s 切换、0 失败、切回≤1、零时长边界、并发计数一致、16MB 内存）；
#   4) go test -race 竞态检测（并发故障观测与锁状态机）；
#   5) 构建并运行 cmd/failoververify 量化门禁，产出
#      artifacts/failover-report.json 与 reports/failover/summary.json；
#   6) 现场演示 go run ./cmd/store failover；
#   7) 读取 summary，任一硬门失败则以非零码退出。
#
# 用法：bash scripts/verify.sh
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
# 兼容不同安装位置的 Go（WSL 下 /usr/local/go/bin 通常可用）。
export PATH="${PATH}:/usr/local/go/bin:/usr/lib/go-1.26/bin:/usr/lib/go/bin"

mkdir -p reports/failover artifacts/verify

step() { printf '\n===== [%s] %s =====\n' "$1" "$2"; }

step 1/7 "Go 工具链"
go version
echo "GOMAXPROCS=${GOMAXPROCS:-$(nproc 2>/dev/null || echo unknown)}"

step 2/7 "gofmt 检查（全仓库）"
unformatted="$(gofmt -l .)"
if [ -n "$unformatted" ]; then
  echo "以下 Go 文件未 gofmt："
  echo "$unformatted"
  gofmt -d $unformatted || true
  exit 1
fi
echo "gofmt clean: 全仓库"

step 3/7 "go vet"
go vet ./...
echo "go vet clean: 全仓库"

step 4/7 "全仓库测试 + failover 包详细用例"
go test -count=1 ./... 2>&1 | tee reports/failover/go-test-all.log
go test -count=1 -v ./internal/failover/ 2>&1 | tee reports/failover/go-test-failover-v.log

step 5/7 "竞态检测（failover 并发核心）"
if command -v gcc >/dev/null 2>&1; then
  CGO_ENABLED=1 go test -race -count=1 -timeout 300s ./internal/failover/... 2>&1 | tee reports/failover/go-test-race-failover.log
  echo "race clean: internal/failover"
else
  echo "[警告] 未找到 gcc，跳过 -race（验收环境为 WSL Ubuntu，通常自带 gcc）"
fi

step 6/7 "量化验收驱动 + 现场演示"
go build -trimpath -ldflags="-s -w" -o artifacts/verify/failoververify ./cmd/failoververify
./artifacts/verify/failoververify --out artifacts/failover-report.json 2>&1 | tee reports/failover/verify.log
echo "--- CLI 演示：go run ./cmd/store failover（10s/1200/5 vs <3s/0/≤1 口径）---"
go run ./cmd/store failover 2>&1 | tee reports/failover/demo.log

step 7/7 "门禁摘要（reports/failover/summary.json）"
python3 -I - <<'PY'
import json
import sys

with open("artifacts/failover-report.json", encoding="utf-8") as f:
    report = json.load(f)

gates = {c["id"]: {"pass": c["pass"], "name": c["name"], "detail": c.get("detail", "")}
         for c in report["checks"]}
summary = {
    "uid": report["uid"],
    "overall_pass": report["pass"],
    "gates": gates,
    "incident": report.get("incident"),
    "boundary": report.get("boundary"),
    "concurrent": report.get("concurrent"),
    "switchLatency": report.get("switchLatency"),
    "memory": report["memory"],
}
with open("reports/failover/summary.json", "w", encoding="utf-8") as f:
    json.dump(summary, f, ensure_ascii=False, indent=2)

print(f"overall_pass = {summary['overall_pass']}")
for c in report["checks"]:
    mark = "PASS" if c["pass"] else "FAIL"
    print(f"  [{mark}] {c['id']} — {c['name']}")

mem = report["memory"]
print(f"  memory: VmRSS={mem['rssBytes']/1048576:.2f}MiB "
      f"VmHWM={mem['hwmBytes']/1048576:.2f}MiB limit={mem['limitBytes']/1048576:.0f}MiB")
inc = report.get("incident") or {}
print(f"  incident: legacySwitchAt={inc.get('legacySwitchAtMs')}ms "
      f"legacyFailures={ (inc.get('legacyWave') or {}).get('clientFailures') } "
      f"legacyFailbacks={inc.get('legacyFailbacks')} "
      f"fixedSwitchDelay={inc.get('fixedSwitchDelayMs')}ms "
      f"fixedZeroFailures={(inc.get('fixedWaveSummary') or {}).get('clientFailures')}")
con = report.get("concurrent") or {}
print(f"  concurrent: requests={con.get('requests')} failures={con.get('clientFailures')} "
      f"observerMismatches={con.get('observerMismatches')} finalMatch={con.get('observerFinalMatch')} "
      f"liveDetectMs={con.get('liveDetectMs')}")

if not summary["overall_pass"]:
    sys.exit(1)
PY

echo
echo "scripts/verify.sh 全部验收通过 ✅ 报告：artifacts/failover-report.json、reports/failover/summary.json"
