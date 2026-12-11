#!/usr/bin/env bash
# 一键验收入口（与 scripts/verify.sh 等价，供平台脚本生成器按惯例发现）。
set -euo pipefail
DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
exec bash "$DIR/verify.sh" "$@"
