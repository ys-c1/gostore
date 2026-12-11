//go:build !linux

package conflict

import "runtime"

// readProcessRSS 在非 Linux 平台退化为 Runtime 堆统计，仅用于报告。
func readProcessRSS() (rssBytes, hwmBytes int64) {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return int64(m.HeapAlloc), int64(m.Sys)
}
