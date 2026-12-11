//go:build linux

package membercheck

import (
	"bufio"
	"os"
	"runtime"
	"strconv"
	"strings"
)

// readProcessMemory 读取当前进程 VmRSS（当前常驻）与 VmHWM（峰值常驻），
// 单位字节。VmHWM 是进程生命周期内 RSS 最高水位，适合作为“常驻内存 16MB
// 以内”的硬证据，且不会因 GC 归还而变小。
func readProcessMemory() (rssBytes, hwmBytes int64, err error) {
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
		kb, perr := strconv.ParseInt(fields[1], 10, 64)
		if perr != nil {
			return 0, 0, perr
		}
		b := kb * 1024
		switch fields[0] {
		case "VmRSS:":
			rssBytes = b
		case "VmHWM:":
			hwmBytes = b
		}
	}
	if err := sc.Err(); err != nil {
		return 0, 0, err
	}
	if rssBytes <= 0 || hwmBytes <= 0 {
		return 0, 0, os.ErrInvalid
	}
	return rssBytes, hwmBytes, nil
}

// cpuModel 读取 CPU 型号用于报告。
func cpuModel() string {
	data, err := os.ReadFile("/proc/cpuinfo")
	if err != nil {
		return runtime.GOOS + "/" + runtime.GOARCH
	}
	for _, line := range strings.Split(string(data), "\n") {
		if strings.HasPrefix(line, "model name") {
			if parts := strings.SplitN(line, ":", 2); len(parts) == 2 {
				return strings.TrimSpace(parts[1])
			}
		}
	}
	return runtime.GOOS + "/" + runtime.GOARCH
}
