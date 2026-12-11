//go:build linux

package vclock

import (
	"os"
	"strconv"
	"strings"
)

// ReadProcessRSS 读取当前进程的常驻内存 VmRSS 与峰值常驻 VmHWM（字节）。
// 验收口径使用独立驱动进程的 VmHWM：它包含 Go 运行时基线，是“常驻内存”
// 最不容易被堆统计掩盖的口径。
func ReadProcessRSS() (rssBytes, hwmBytes int64) {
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
