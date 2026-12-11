//go:build linux

package witnesscheck

import (
	"os"
	"strconv"
	"strings"
)

// readProcessRSS 读取当前进程的常驻内存 VmRSS 与峰值常驻 VmHWM（字节）。
// VmHWM 即“常驻内存”验收口径下的峰值 RSS。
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

// cpuModel 读取 /proc/cpuinfo 的 model name，供报告记录实测机器。
func cpuModel() string {
	data, err := os.ReadFile("/proc/cpuinfo")
	if err != nil {
		return "linux"
	}
	for _, line := range strings.Split(string(data), "\n") {
		if strings.HasPrefix(line, "model name") {
			parts := strings.SplitN(line, ":", 2)
			if len(parts) == 2 {
				return strings.TrimSpace(parts[1])
			}
		}
	}
	return "linux"
}
