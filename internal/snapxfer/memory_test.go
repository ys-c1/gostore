//go:build !race

package snapxfer

import (
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
)

// vmHWM 读取本进程常驻内存峰值（字节）；非 Linux 环境返回 0。
func vmHWM(t *testing.T) int64 {
	t.Helper()
	data, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return 0
	}
	for _, line := range strings.Split(string(data), "\n") {
		if strings.HasPrefix(line, "VmHWM:") {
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
	}
	return 0
}

// 验收项：500MB 快照、1024 字节块、中途 3 次中断，常驻内存峰值 ≤ 64MB。
// 源与临时文件均为稀疏文件，500MB 不占实际磁盘；测试耗时主要是几次
// 500MB 流式写入，故在 -short 下跳过。
func Test500MBResidentMemory(t *testing.T) {
	if testing.Short() {
		t.Skip("短模式跳过 500MB 验收")
	}
	const (
		size       = 500 << 20 // 500 MiB
		chunk      = 1024
		memLimit   = 64 << 20
		wantChunks = size / chunk // 488281
	)
	dir := t.TempDir()
	srcPath, sum := mkSourceFile(t, dir, size)
	plan, err := NewPlan("snap-500m", size, chunk, sum)
	if err != nil {
		t.Fatal(err)
	}
	if plan.Chunks != wantChunks {
		t.Fatalf("块数 %d 应为 %d", plan.Chunks, wantChunks)
	}

	runtime.GC()
	before := vmHWM(t)

	fc := newFaultCtrl(plan, true)
	st := runInstall(t, srcPath, plan,
		filepath.Join(dir, "work"),
		filepath.Join(dir, "out.snap"), fc)

	runtime.GC()
	after := vmHWM(t)

	if fc.interruptions != 3 {
		t.Fatalf("中断数应为 3，实际 %d", fc.interruptions)
	}
	limit := Budget(size, DefaultBudgetRatio)
	if st.SentBytes > limit {
		t.Fatalf("重传 %d 超预算 %d", st.SentBytes, limit)
	}
	t.Logf("500MB 快照 %d 块，3 次中断分 %d 轮；线路字节 %d / 预算 %d（1.1x），比例 %.4f",
		plan.Chunks, st.Rounds, st.SentBytes, limit, float64(st.SentBytes)/float64(size))
	assertInstalled(t, srcPath, filepath.Join(dir, "out.snap"), size, sum)

	heap := int64(heapAllocKB() * 1024)
	if heap > memLimit {
		t.Fatalf("Go 堆峰值 %d 超过 64MB", heap)
	}
	if after > 0 {
		t.Logf("VmHWM before=%dKB after=%dKB（限额 64MB），堆峰值 %dKB",
			before/1024, after/1024, heap/1024)
		if after > memLimit {
			t.Fatalf("常驻内存峰值 %d 超过 64MB", after)
		}
	} else {
		t.Logf("/proc 不可用，仅校验 Go 堆峰值 %dKB（限额 64MB）", heap/1024)
	}
}

func heapAllocKB() uint64 {
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	return ms.HeapAlloc / 1024
}
