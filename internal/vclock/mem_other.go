//go:build !linux

package vclock

import "runtime"

// ReadProcessRSS 在非 Linux 平台退化为 Runtime 堆/Sys 统计，仅用于报告，
// 真正的 16MiB 常驻闸门由 Linux 独立驱动按 VmHWM 执行。
func ReadProcessRSS() (rssBytes, hwmBytes int64) {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return int64(m.HeapAlloc), int64(m.Sys)
}
