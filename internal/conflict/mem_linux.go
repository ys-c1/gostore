//go:build linux

package conflict

import (
	"os"
	"strconv"
	"strings"
)

// readProcessRSS 读取当前进程的常驻内存（VmRSS）与峰值常驻（VmHWM），
// 单位字节。VmHWM 即“常驻内存”验收口径下的峰值 RSS。
func readProcessRSS() (rssBytes, hwmBytes int64) {
	data, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return 0, 0
	}
	for _, line := range strings.Split(string(data), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		kb, err := strconv.ParseInt(fields[1], 10, 64)
		if err != nil {
			continue
		}
		switch fields[0] {
		case "VmRSS:":
			rssBytes = kb * 1024
		case "VmHWM:":
			hwmBytes = kb * 1024
		}
	}
	return rssBytes, hwmBytes
}
