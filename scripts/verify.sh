#!/usr/bin/env bash
# 兼容入口：历史惯例中的 scripts/verify.sh 等价于 scripts/acceptance.sh。
set -euo pipefail
DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
exec bash "$DIR/acceptance.sh" "$@"
