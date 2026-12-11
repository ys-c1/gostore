#!/usr/bin/env bash
# 验收入口别名：与 scripts/verify.sh 等价，便于按 acceptance.sh 习惯调用。
set -euo pipefail
DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
exec bash "$DIR/verify.sh" "$@"
