//go:build linux && !race

package leaderlease

import (
	"fmt"
	"os"
	"os/exec"
	"runtime/debug"
	"strconv"
	"strings"
	"testing"
)

// 与任务族其它 8MiB 内存验收同一口径：VmHWM 是进程级常驻峰值。
// 直接在本测试二进制里测量会被同包其它测试与 -count=N 的累积峰值污染，
// 因此父测试重新执行当前测试二进制、只跑内存探针子用例，在干净进程里
// 测量 300+300 规模 workload 的真实常驻峰值。-race 下本文件整体排除
// （race 运行时自身的内存开销不代表交付模块），竞态由其余测试覆盖。

const (
	memChildEnv    = "LEADERLEASE_MEM_CHILD"
	memMarker      = "LEADERLEASE_VMHWM_BYTES="
	memLimitBytes  = int64(8 << 20) // 8 MiB
	memProbeRounds = 3
)

func readSelfVMHWM() int64 {
	data, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return 0
	}
	for _, line := range strings.Split(string(data), "\n") {
		if !strings.HasPrefix(line, "VmHWM:") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 2 {
			return 0
		}
		kb, err := strconv.ParseInt(fields[1], 10, 64)
		if err != nil {
			return 0
		}
		return kb * 1024
	}
	return 0
}

// TestMemoryProbeChild 是内存探针子进程入口：仅在环境变量置位时运行
// 有界 worker 的 300+300 事故 workload，并把 VmHWM 打到标准输出。
func TestMemoryProbeChild(t *testing.T) {
	if os.Getenv(memChildEnv) != "1" {
		t.Skip("内存探针子进程入口")
	}
	// 与 cmd/leasecheck 探针相同的进程自身约束，压低运行时底噪。
	debug.SetGCPercent(20)
	debug.SetMemoryLimit(4 << 20)

	r := RunMemoryProbeWorkload(4)
	if !r.InvariantsHold {
		t.Fatalf("内存探针 workload 不变量失败：%+v", r)
	}
	debug.FreeOSMemory()
	hwm := readSelfVMHWM()
	fmt.Printf("%s%d\n", memMarker, hwm)
}

// TestAcceptanceResidentMemoryUnder8MB 验收：常驻内存 8MB 以内。
func TestAcceptanceResidentMemoryUnder8MB(t *testing.T) {
	if readSelfVMHWM() == 0 {
		t.Skip("无法读取 /proc/self/status VmHWM，跳过内存门禁")
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("取测试二进制路径失败：%v", err)
	}

	var maxHWM int64
	for round := 0; round < memProbeRounds; round++ {
		cmd := exec.Command(exe, "-test.run=^TestMemoryProbeChild$", "-test.count=1")
		cmd.Env = append(os.Environ(), memChildEnv+"=1")
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("内存探针子进程第 %d 次执行失败：%v\n输出:\n%s", round+1, err, out)
		}
		var hwm int64
		found := false
		for _, line := range strings.Split(string(out), "\n") {
			if strings.HasPrefix(line, memMarker) {
				v, perr := strconv.ParseInt(strings.TrimPrefix(line, memMarker), 10, 64)
				if perr != nil {
					t.Fatalf("解析探针输出失败：%q: %v", line, perr)
				}
				hwm, found = v, true
			}
		}
		if !found || hwm == 0 {
			t.Fatalf("未从探针输出取到 VmHWM，输出:\n%s", out)
		}
		if hwm > maxHWM {
			maxHWM = hwm
		}
		t.Logf("探针第 %d 次 VmHWM=%.2fMiB", round+1, float64(hwm)/1048576)
	}
	t.Logf("干净进程探针 max VmHWM=%.2fMiB（限额 8MiB）；父测试进程 VmHWM=%.2fMiB",
		float64(maxHWM)/1048576, float64(readSelfVMHWM())/1048576)
	if maxHWM > memLimitBytes {
		t.Fatalf("模块常驻峰值 %.2fMiB 超过 8MiB 限额", float64(maxHWM)/1048576)
	}
}
