//go:build !linux

package membercheck

import "runtime"

// readProcessMemory 在非 Linux 平台退化为 Go 堆统计，仅用于报告；
// 硬门以 Linux 验收驱动（本作业目标环境）的 /proc/self/status 为准。
func readProcessMemory() (rssBytes, hwmBytes int64, err error) {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return int64(m.HeapAlloc), int64(m.Sys), nil
}

func cpuModel() string { return runtime.GOOS + "/" + runtime.GOARCH }
