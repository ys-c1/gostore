//go:build linux

package reconcile

import (
	"os"
	"runtime"
	"strconv"
	"strings"
)

// ProcessMemory 读取本进程常驻内存口径。
//
//	HWM  = VmHWM：历史峰值 RSS（“常驻内存 64MB 以内”的验收口径，
//	       与兄弟验收驱动一致，go test 测试二进制不作为该口径）；
//	RSS  = VmRSS：当前常驻集；
//	Heap = runtime.MemStats.HeapAlloc：Go 堆存活量。
//
// 读取失败时对应字段为 0；调用方的门控要求 HWM>0 才判通过，
// 避免度量路径本身失效时假阳性。
func ProcessMemory() (hwmBytes, rssBytes, heapAllocBytes uint64) {
	if data, err := os.ReadFile("/proc/self/status"); err == nil {
		for _, line := range strings.Split(string(data), "\n") {
			if strings.HasPrefix(line, "VmHWM:") {
				if v, ok := parseKBLine(line); ok {
					hwmBytes = v * 1024
				}
			} else if strings.HasPrefix(line, "VmRSS:") {
				if v, ok := parseKBLine(line); ok {
					rssBytes = v * 1024
				}
			}
		}
	}
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	return hwmBytes, rssBytes, ms.HeapAlloc
}

func parseKBLine(line string) (uint64, bool) {
	fields := strings.Fields(line)
	if len(fields) < 2 {
		return 0, false
	}
	v, err := strconv.ParseUint(fields[1], 10, 64)
	if err != nil {
		return 0, false
	}
	return v, true
}
