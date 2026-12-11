#!/usr/bin/env bash
# leaseread（本地读有效期）验收脚本。
# 逐条对应任务验收口径：
#   1) 有效期一过（now >= Until）就不再走本地读 —— 边界闸门测试
#   2) 读到已删数据为 0（事故规模 300）           —— 事故复现 + 修复主场景
#   3) 单次判断 <= 0.05ms（50us）                  —— 延迟门禁 + benchmark
#   4) 常驻内存 <= 8MB                            —— 干净进程 VmHWM 门禁
#   5) 并发读有效期状态一致                        —— 屏障一致性 + 并发/race
#   6) 正好剩 0ms 边界不退化                       —— 精确相等边界表
#
# 用法：bash reports/leaseread/verify.sh
# 退出码非 0 即验收失败；完整日志写入 reports/leaseread/logs/。
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
LOG_DIR="${SCRIPT_DIR}/logs"
mkdir -p "${LOG_DIR}"

# 兼容不同机器上的 go 安装位置。
if ! command -v go >/dev/null 2>&1; then
  for p in /usr/local/go/bin /usr/lib/go/bin /usr/bin; do
    [ -x "${p}/go" ] && export PATH="${p}:${PATH}" && break
  done
fi
GO="${GO:-go}"
cd "${REPO_ROOT}"

MASTER_LOG="${LOG_DIR}/verify.log"
: > "${MASTER_LOG}"

run_step() {
  local name="$1"; shift
  local log="${LOG_DIR}/${name}.log"
  echo "==================================================================" | tee -a "${MASTER_LOG}"
  echo "[STEP] ${name}: $*" | tee -a "${MASTER_LOG}"
  echo "==================================================================" | tee -a "${MASTER_LOG}"
  if "$@" >"${log}" 2>&1; then
    echo "[PASS] ${name}（日志 ${log}）" | tee -a "${MASTER_LOG}"
    tail -n 5 "${log}" | sed 's/^/    | /' | tee -a "${MASTER_LOG}"
  else
    echo "[FAIL] ${name}，详见 ${log}" | tee -a "${MASTER_LOG}"
    tail -n 60 "${log}" | tee -a "${MASTER_LOG}"
    exit 1
  fi
}

echo "leaseread acceptance verification @ $(date -Is)" | tee "${MASTER_LOG}"
"${GO}" version | tee -a "${MASTER_LOG}"
uname -a | tee -a "${MASTER_LOG}"

# 0. 格式与静态检查（只检查本次改动的包）。
if ! command -v gofmt >/dev/null 2>&1; then
  GOFMT="$( "${GO}" env GOROOT )/bin/gofmt"
else
  GOFMT="gofmt"
fi
unformatted="$("${GOFMT}" -l internal/leaseread/ 2>&1 || true)"
if [ -n "${unformatted}" ]; then
  echo "[FAIL] gofmt 未格式化: ${unformatted}" | tee -a "${MASTER_LOG}"
  exit 1
fi
echo "[PASS] gofmt 干净" | tee -a "${MASTER_LOG}"
run_step "01-vet" "${GO}" vet ./internal/leaseread/

# 1. 全仓库回归：41 个包的既有测试 + 新增测试全部通过。
run_step "02-go-test-all" "${GO}" test ./... -count=1

# 2. leaseread 全部验收测试（-v 保留每条验收项的实测日志）。
run_step "03-leaseread-acceptance-v" "${GO}" test ./internal/leaseread/ -count=1 -v

# 3. 并发与数据竞争：race 检测器跑目标包（内存门禁文件带 !race 标签，
#    其 8MB 口径由步骤 2 的子进程探针在非 race 下裁决）。
if command -v gcc >/dev/null 2>&1; then
  run_step "04-race" env CGO_ENABLED=1 "${GO}" test -race ./internal/leaseread/ -count=1
else
  echo "[SKIP] 未检测到 gcc，跳过 -race（步骤 3 已覆盖并发断言）" | tee -a "${MASTER_LOG}"
fi

# 4. 单次判断性能基准（ns/op 与 allocs/op），门槛由步骤 3 的
#    TestAcceptanceJudgmentLatencyUnder50Microseconds 硬性裁决。
run_step "05-bench" "${GO}" test ./internal/leaseread/ -run '^$' \
  -bench 'BenchmarkReadable|BenchmarkValidAtNS|BenchmarkLocalCacheGate' \
  -benchtime=500000x -count=1

echo "==================================================================" | tee -a "${MASTER_LOG}"
echo "ALL ACCEPTANCE STEPS PASSED @ $(date -Is)" | tee -a "${MASTER_LOG}"
echo "关键实测见 logs/03-leaseread-acceptance-v.log 与 logs/05-bench.log" | tee -a "${MASTER_LOG}"
