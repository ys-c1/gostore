//go:build linux && !race

package leaseread

import (
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"
)

// lrVMHWM 读取本进程常驻内存峰值 VmHWM（字节）；读不到返回 0。
// 与任务族其它模块（replicaset/tomb 等）的内存验收同一口径：
// /proc/self/status 的 VmHWM 是进程级常驻峰值，包含 Go 运行时基线。
func lrVMHWM() int64 {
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

const lrMemoryChildEnv = "LR_LEASEREAD_MEM_CHILD"
const lrMemoryMarker = "LR_LEASEREAD_VMHWM_BYTES="

// lrRunMemoryWorkload 跑满事故规模 300 键的“写入带值 → 权威删除 →
// 边界回源裁决 → 多轮读墓碑 → Sweep 周转 → 再写 300 键”全序列，
// 并返回 workload 结束后的进程 VmHWM。
func lrRunMemoryWorkload(t *testing.T) int64 {
	t.Helper()
	src := newMemSource()
	fc := NewFixedClock(incidentDeadlineNS)
	c := NewLocalCache(src, WithClock(fc))

	payload := strings.Repeat("x", 24)
	for i := 0; i < incidentN; i++ {
		key := lrKey(i)
		value := "value-" + payload
		c.PutAt(key, value, int64(i+1), incidentDeadlineNS)
		src.Put(key, value, int64(i+1))
	}
	for i := 0; i < incidentN; i++ {
		src.Delete(lrKey(i), 10)
	}

	// 三轮边界读：第一轮回源建墓碑，后两轮命中本地墓碑。
	for round := 0; round < 3; round++ {
		for i := 0; i < incidentN; i++ {
			r, err := c.ReadAt(lrKey(i), incidentDeadlineNS)
			if err != nil {
				t.Fatal(err)
			}
			if r.Value != "" || !r.Deleted {
				t.Fatalf("内存场景第 %d 轮键 %d 结果异常: %+v", round, i, r)
			}
		}
	}

	// 墓碑保留期到期后 Sweep 回收，再写入新的 300 键模拟槽位周转。
	if n := c.Sweep(incidentDeadlineNS + int64(60*time.Second)); n != incidentN {
		t.Fatalf("Sweep 回收 %d 个槽位，want %d", n, incidentN)
	}
	for i := 0; i < incidentN; i++ {
		c.PutAt(lrKey(i), "new-value-"+payload, int64(1000+i), incidentDeadlineNS+int64(time.Hour))
	}
	if c.Len() != incidentN {
		t.Fatalf("周转后槽位=%d，want %d", c.Len(), incidentN)
	}
	return lrVMHWM()
}

// TestLrMemoryProbeChild 是在独立子进程里执行的内存探针：仅当环境变量
// LR_LEASEREAD_MEM_CHILD=1 时运行 workload 并把 VmHWM 打到标准输出。
func TestLrMemoryProbeChild(t *testing.T) {
	if os.Getenv(lrMemoryChildEnv) != "1" {
		t.Skip("内存探针子进程入口")
	}
	hwm := lrRunMemoryWorkload(t)
	fmt.Printf("%s%d\n", lrMemoryMarker, hwm)
}

// TestAcceptanceResidentMemoryUnder8MB 验收：常驻内存 8MB 以内。
//
// VmHWM 是整个测试进程的历史峰值；若直接在本测试二进制里测量，同包
// 其它测试（以及 -count=N 重复执行）累积的峰值会污染这个模块自身的
// 占用读数。因此这里重新执行当前测试二进制、只跑内存探针子用例，
// 在一个干净进程里测量 300 键事故 workload 的真实常驻峰值，再按
// 8MiB 门禁裁决。子进程失败（含 workload 断言失败）同样让本测试失败。
func TestAcceptanceResidentMemoryUnder8MB(t *testing.T) {
	const memLimit = 8 << 20 // 8 MiB

	if lrVMHWM() == 0 {
		t.Skip("无法读取 /proc/self/status VmHWM，跳过内存门禁")
	}

	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("取测试二进制路径失败: %v", err)
	}
	cmd := exec.Command(exe, "-test.run=^TestLrMemoryProbeChild$", "-test.count=1")
	cmd.Env = append(os.Environ(), lrMemoryChildEnv+"=1")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("内存探针子进程执行失败: %v\n输出:\n%s", err, out)
	}

	var hwm int64
	for _, line := range strings.Split(string(out), "\n") {
		if strings.HasPrefix(line, lrMemoryMarker) {
			v, parseErr := strconv.ParseInt(strings.TrimPrefix(line, lrMemoryMarker), 10, 64)
			if parseErr != nil {
				t.Fatalf("解析内存探针输出失败: %q: %v", line, parseErr)
			}
			hwm = v
		}
	}
	if hwm == 0 {
		t.Fatalf("未从探针输出中取到 VmHWM，输出:\n%s", out)
	}

	t.Logf("干净进程内 300 键事故 workload 的 VmHWM=%dKB（限额 8192KB）；父进程当前 VmHWM=%dKB",
		hwm/1024, lrVMHWM()/1024)
	if hwm > memLimit {
		t.Fatalf("模块常驻峰值 %d 字节（%dKB）超过 8MB 限额 %d 字节", hwm, hwm/1024, memLimit)
	}
}
