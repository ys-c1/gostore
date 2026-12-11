//go:build !linux

package crossdc

import "runtime"

// ReadProcessRSS 在非 Linux 平台退化为 Go 堆/Sys 统计，仅用于报告；
// 验收的 16MiB 口径在 Linux/WSL2 上以 VmHWM 为准。
func ReadProcessRSS() (rssBytes, hwmBytes int64) {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return int64(m.HeapAlloc), int64(m.Sys)
}
