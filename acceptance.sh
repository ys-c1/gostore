#!/usr/bin/env bash
# 仓库根验收入口（兼容按根目录惯例发现 acceptance.sh 的评测器）。
# 真正的验收流程在 scripts/acceptance.sh。
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
exec bash "$ROOT/scripts/acceptance.sh" "$@"
