//go:build linux

package split

import (
	"bufio"
	"os"
	"strconv"
	"strings"
)

// ProcessRSS 从 /proc/self/status 读取当前常驻内存 VmRSS 与峰值常驻 VmHWM（字节）。
//
// 读取失败或字段缺失时返回 ok=false。验收门禁必须把 ok=false 当作失败，
// 绝不能把“读不到”当成 0 从而让 32MiB 内存门静默通过。
func ProcessRSS() (rssBytes, hwmBytes int64, ok bool) {
	f, err := os.Open("/proc/self/status")
	if err != nil {
		return 0, 0, false
	}
	defer f.Close()

	foundRSS, foundHWM := false, false
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := sc.Text()
		var target *int64
		switch {
		case strings.HasPrefix(line, "VmRSS:"):
			target = &rssBytes
		case strings.HasPrefix(line, "VmHWM:"):
			target = &hwmBytes
		default:
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		kib, err := strconv.ParseInt(fields[1], 10, 64)
		if err != nil || kib <= 0 {
			continue
		}
		*target = kib * 1024
		if strings.HasPrefix(line, "VmRSS:") {
			foundRSS = true
		} else {
			foundHWM = true
		}
	}
	if err := sc.Err(); err != nil {
		return 0, 0, false
	}
	return rssBytes, hwmBytes, foundRSS && foundHWM
}
