//go:build linux

package hint

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
)

// hintVMHWM 读取本进程常驻内存峰值 VmHWM（字节），读不到返回 0。
// 与仓库其它模块的内存验收同一口径：/proc/self/status 的 VmHWM。
func hintVMHWM() int64 {
	data, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return 0
	}
	for _, line := range strings.Split(string(data), "\n") {
		if !strings.HasPrefix(line, "VmHWM:") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) != 3 {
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

const hintMemChildEnv = "HINT_MEM_CHILD"
const hintMemMarker = "HINT_VMHWM_BYTES="

// hintMemoryWorkload 跑满 1200 条事故规模：离线记录 → 恢复补送的全序列，
// 返回结束后的 VmHWM。
func hintMemoryWorkload(t *testing.T) int64 {
	t.Helper()
	q, err := NewQueue(5000, 4096)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 1200; i++ {
		if err := q.RecordWrite(hKey(i), 3, 1000); err != nil {
			t.Fatal(err)
		}
	}
	sink := newSink()
	replay, err := NewReplay(q, sink.Deliver, ReplayConfig{})
	if err != nil {
		t.Fatal(err)
	}
	replay.clock = fixedClock(2000)
	if d, f := replay.ReplayAll(context.Background(), 3); d != 1200 || f != 0 {
		t.Fatalf("内存 workload 补送 %d/%d", d, f)
	}
	return hintVMHWM()
}

// TestHintMemoryProbeChild 是独立子进程内的内存探针入口（仅环境变量触发）。
func TestHintMemoryProbeChild(t *testing.T) {
	if os.Getenv(hintMemChildEnv) != "1" {
		t.Skip("内存探针子进程入口")
	}
	hwm := hintMemoryWorkload(t)
	fmt.Printf("%s%d\n", hintMemMarker, hwm)
}

// TestAcceptanceResidentMemoryUnder32MB 验收：常驻内存 32MB 以内。
// 在干净子进程里测量 1200 条事故 workload 的进程峰值，避免同包其它测试
// 与 -count 重复运行的峰值污染读数。
func TestAcceptanceResidentMemoryUnder32MB(t *testing.T) {
	const memLimit = 32 << 20

	if hintVMHWM() == 0 {
		t.Skip("无法读取 /proc/self/status VmHWM，跳过内存门禁")
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("取测试二进制路径失败: %v", err)
	}
	cmd := exec.Command(exe, "-test.run=^TestHintMemoryProbeChild$", "-test.count=1")
	cmd.Env = append(os.Environ(), hintMemChildEnv+"=1")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("内存探针子进程失败: %v\n输出:\n%s", err, out)
	}
	var hwm int64
	for _, line := range strings.Split(string(out), "\n") {
		if strings.HasPrefix(line, hintMemMarker) {
			v, parseErr := strconv.ParseInt(strings.TrimPrefix(line, hintMemMarker), 10, 64)
			if parseErr != nil {
				t.Fatalf("解析内存探针输出失败: %q: %v", line, parseErr)
			}
			hwm = v
		}
	}
	if hwm == 0 {
		t.Fatalf("未取到 VmHWM，输出:\n%s", out)
	}
	t.Logf("干净进程 1200 条事件 workload VmHWM=%dKB（限额 32768KB）", hwm/1024)
	if hwm > memLimit {
		t.Fatalf("常驻峰值 %d 字节（%dKB）超过 32MB 限额", hwm, hwm/1024)
	}
}
