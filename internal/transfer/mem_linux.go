//go:build linux

package transfer

import (
	"bufio"
	"errors"
	"os"
	"strconv"
	"strings"
)

// ErrMemUnavailable 表示无法从 /proc/self/status 读到真实内存读数。
// 调用方必须把它当作验收失败，而不是把 0 与上限比较后误判通过。
var ErrMemUnavailable = errors.New("transfer: 无法读取 /proc/self/status 的 VmRSS/VmHWM")

// ProcessMemory 返回当前进程的常驻内存（VmRSS，字节）与峰值常驻
// （VmHWM，字节）。VmHWM 是进程生命周期内 RSS 的最高水位，
// 不会因 GC 或归还内存而变小，适合作为“常驻内存 16MB 以内”的硬证据。
func ProcessMemory() (rssBytes int64, hwmBytes int64, err error) {
	f, err := os.Open("/proc/self/status")
	if err != nil {
		return 0, 0, err
	}
	defer f.Close()

	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := sc.Text()
		if !strings.HasPrefix(line, "VmRSS:") && !strings.HasPrefix(line, "VmHWM:") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		kB, perr := strconv.ParseInt(fields[1], 10, 64)
		if perr != nil {
			return 0, 0, perr
		}
		bytes := kB * 1024
		switch fields[0] {
		case "VmRSS:":
			rssBytes = bytes
		case "VmHWM:":
			hwmBytes = bytes
		}
	}
	if err := sc.Err(); err != nil {
		return 0, 0, err
	}
	if rssBytes <= 0 || hwmBytes <= 0 {
		return 0, 0, ErrMemUnavailable
	}
	return rssBytes, hwmBytes, nil
}
