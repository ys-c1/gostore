//go:build !linux

package reconcile

import "runtime"

// ProcessMemory 在非 Linux 平台仅返回 Go 堆存活量；
// HWM/RSS 为 0，门控会因 HWM==0 而不执行 Linux 口径判定。
func ProcessMemory() (hwmBytes, rssBytes, heapAllocBytes uint64) {
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	return 0, 0, ms.HeapAlloc
}
