//go:build !linux

package xcluster

// ProcessMemory 在非 Linux 平台无法读取 /proc，返回 ErrMemUnavailable。
// 本任务的验收环境是 WSL/Linux。
func ProcessMemory() (rssBytes int64, hwmBytes int64, err error) {
	return 0, 0, ErrMemUnavailable
}
