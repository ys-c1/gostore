//go:build !linux

package witnesscheck

import "runtime"

// readProcessRSS 在非 Linux 平台退化为 Go 堆统计，仅用于报告。
func readProcessRSS() (rssBytes, hwmBytes int64) {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return int64(m.HeapAlloc), int64(m.Sys)
}

// cpuModel 在非 Linux 平台只报告架构。
func cpuModel() string { return runtime.GOOS + "/" + runtime.GOARCH }
