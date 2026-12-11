//go:build !linux

package transfer

import "errors"

// ErrMemUnavailable 在非 Linux 平台上表示 proc 内存口径不可用。
var ErrMemUnavailable = errors.New("transfer: 仅在 Linux 上支持 /proc/self/status 内存读数")

// ProcessMemory 在非 Linux 平台返回不可用错误；16MB 硬门由
// Linux/WSL 验收驱动与测试执行。
func ProcessMemory() (int64, int64, error) { return 0, 0, ErrMemUnavailable }
