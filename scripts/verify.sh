#!/usr/bin/env bash
# gostore/internal/merge 分片合并上限事故一键验收。
#
# 覆盖题面全部验收口径：
#   1) gofmt / go vet 静态检查；
#   2) 全仓库 go test ./...（含既有 TestMerge 与全部模块骨架测试）；
#   3) internal/merge 包 -v 验收测试（边界/1200 事故/300 写/并发/时延/内存）；
#   4) go test -race 竞态检测（合并并发与并发写入）；
#   5) 构建并运行 cmd/mergeverify 量化门禁（1200>1000 不合并、朴素对照
#      复现 300 次失败、修复后写失败 0、恰好 1000 边界不退化、
#      判定 p99≤0.05ms、并发键数一致、VmHWM≤16MiB），
#      产出 artifacts/merge-report.json 与 reports/merge/summary.json；
#   6) 现场演示 go run ./cmd/store merge；
#   7) 读取 summary，任一硬门失败则以非零码退出。
#
# 用法：bash scripts/verify.sh
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
# 兼容不同安装位置的 Go（WSL 下 /usr/local/go/bin 通常可用）。
export PATH="${PATH}:/usr/local/go/bin:/usr/lib/go-1.26/bin:/usr/lib/go/bin"

mkdir -p bin reports/merge artifacts/verify

step() { printf '\n===== [%s] %s =====\n' "$1" "$2"; }

step 1/7 "Go 工具链"
go version
echo "GOMAXPROCS=${GOMAXPROCS:-$(nproc 2>/dev/null || echo unknown)}"

step 2/7 "gofmt 检查（交付包）"
unformatted="$(gofmt -l internal/merge cmd/mergeverify cmd/store)"
if [ -n "$unformatted" ]; then
  echo "以下文件未 gofmt："
  echo "$unformatted"
  gofmt -d $unformatted || true
  exit 1
fi
echo "gofmt clean: internal/merge cmd/mergeverify cmd/store"

step 3/7 "go vet"
go vet ./internal/merge/... ./cmd/mergeverify/ ./cmd/store/
echo "go vet clean"

step 4/7 "全仓库测试 + merge 包详细用例"
go test -count=1 ./... 2>&1 | tee reports/merge/go-test-all.log
go test -count=1 -v ./internal/merge/ 2>&1 | tee reports/merge/go-test-merge-v.log

step 5/7 "竞态检测（merge 并发核心）"
if command -v gcc >/dev/null 2>&1; then
  CGO_ENABLED=1 go test -race -count=1 -timeout 300s ./internal/merge/... 2>&1 | tee reports/merge/go-test-race-merge.log
  echo "race clean: internal/merge"
else
  echo "[警告] 未找到 gcc，跳过 -race（验收环境为 WSL Ubuntu，通常自带 gcc）"
fi

step 6/7 "量化验收驱动 + 现场演示"
go build -trimpath -ldflags="-s -w" -o bin/mergeverify ./cmd/mergeverify
./bin/mergeverify --out artifacts/merge-report.json 2>&1 | tee reports/merge/verify.log
echo "--- CLI 演示：go run ./cmd/store merge（1200/300/1000 边界口径）---"
go run ./cmd/store merge 2>&1 | tee reports/merge/demo.log

step 7/7 "门禁摘要（reports/merge/summary.json）"
python3 -I - <<'PY'
import json
import sys

with open("artifacts/merge-report.json", encoding="utf-8") as f:
    report = json.load(f)

gates = {c["id"]: {"pass": c["pass"], "name": c["name"], "detail": c.get("detail", "")}
         for c in report["checks"]}
summary = {
    "uid": report["uid"],
    "overall_pass": report["pass"],
    "gates": gates,
    "decisionLatency": report["decisionLatency"],
    "batchNsPerDecision": report.get("batchNsPerDecision"),
    "memory": report["memory"],
    "metrics": report["metrics"],
}
with open("reports/merge/summary.json", "w", encoding="utf-8") as f:
    json.dump(summary, f, ensure_ascii=False, indent=2)

print(f"overall_pass = {summary['overall_pass']}")
for c in report["checks"]:
    mark = "PASS" if c["pass"] else "FAIL"
    print(f"  [{mark}] {c['id']} — {c['name']}")

mem = report["memory"]
print(f"  memory: VmRSS={mem['rssBytes']/1048576:.2f}MiB "
      f"VmHWM={mem['hwmBytes']/1048576:.2f}MiB limit={mem['limitBytes']/1048576:.0f}MiB")
lat = report["decisionLatency"]
print(f"  latency: p50={lat['p50Ns']}ns p99={lat['p99Ns']}ns mean={lat['meanNs']:.1f}ns "
      f"budget=50000ns")

if not summary["overall_pass"]:
    sys.exit(1)
PY

echo
echo "scripts/verify.sh 全部验收通过 ✅ 报告：artifacts/merge-report.json、reports/merge/summary.json"
