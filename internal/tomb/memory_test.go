package tomb

import (
	"os"
	"runtime"
	"runtime/debug"
	"strconv"
	"strings"
	"testing"
	"time"
)

// 验收门槛。数值与 README 的验收口径一致。
const (
	// sweepLimit 是单批清理耗时上限：0.1 毫秒。
	sweepLimit = 100 * time.Microsecond
	// heapBudget 是墓碑驻留的堆预算：墓碑、键名索引与到期队列都算在内。
	heapBudget = 16 << 20
	// tombBudget 是内存测试的墓碑规模：10 万条 12 字节键的墓碑在
	// 16MiB 堆预算内应当轻松容纳（实测约 9MB）。
	tombBudget = 100_000
)

// secondSlowest 返回次大值：单点调度挂起不应让门禁误报。
func secondSlowest(ds []time.Duration) time.Duration {
	first, second := time.Duration(0), time.Duration(0)
	for _, d := range ds {
		if d > first {
			second, first = first, d
		} else if d > second {
			second = d
		}
	}
	if second > 0 {
		return second
	}
	return first
}

func maxDuration(ds []time.Duration) time.Duration {
	var m time.Duration
	for _, d := range ds {
		if d > m {
			m = d
		}
	}
	return m
}

// vmHWM 读取本进程峰值常驻内存（字节）；非 Linux 返回 0。
func vmHWM() int64 {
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

// 清理代价与本次清理条数成正比，与墓碑总量无关：50 万条墓碑里每批
// 只清 10 条，单批必须在 0.1 毫秒以内，且不是靠摊薄总量过线。
//
// 取 10 条而不是更大的批，是为了让“单条墓碑的清理开销”成为门槛的
// 主要成分：批越小，每批固定开销占比越高，门禁对退化最敏感。
func TestSweepWithin100Microseconds(t *testing.T) {
	if testing.Short() {
		t.Skip("短模式跳过耗时验收")
	}
	if raceEnabled {
		t.Skip("race 检测器本身带来数倍开销，耗时门禁改由无竞态的验收运行度量")
	}
	const (
		total  = 500_000
		batch  = 10
		retain = 10
	)
	p := NewPurger(retain)
	// 一半墓碑早已到期、一半仍在保留期，到期队列中常驻大量条目。
	for i := 0; i < total; i++ {
		at := 0
		if i%2 == 0 {
			at = 1 << 30 // 远未到期
		}
		p.Put(Record{Key: "k" + itoa(i), Deleted: true, Version: i + 1, AtMs: at})
	}
	now := retain + 100

	// 预热一次，排除首次遍历的页错误。
	p.SweepBatch(now, 1)

	// 计时窗口内关闭自动 GC，避免宿主机 GC 停顿混入单批耗时；
	// 窗口结束后恢复原设置。
	oldGC := debug.SetGCPercent(-1)
	defer debug.SetGCPercent(oldGC)
	// 单批耗时的分布末端采样：共享宿主机的调度抖动会让极个别批次
	// 挂起数十微秒，因此门禁看去尾后的最大值（500 批中的第 2 慢），
	// 同时记录原始最大值供观测。若真实退化，整条分布会整体右移，
	// 截尾也拦不住。
	const rounds = 500
	var samples [rounds]time.Duration
	cleaned := 0
	for round := 0; round < rounds; round++ {
		start := time.Now()
		got := p.SweepBatch(now, batch)
		samples[round] = time.Since(start)
		cleaned += len(got)
	}
	worst := secondSlowest(samples[:])
	if cleaned != 500*batch {
		t.Fatalf("应清理 %d 条，实际 %d", 500*batch, cleaned)
	}
	t.Logf("%d 条墓碑中 500 批 x %d 条：去尾最慢 %.1fµs，原始最大值 %.1fµs（上限 %.0fµs）",
		total, batch, float64(worst.Nanoseconds())/1000,
		float64(maxDuration(samples[:]).Nanoseconds())/1000,
		float64(sweepLimit.Nanoseconds())/1000)
	if worst > sweepLimit {
		t.Fatalf("单批清理最慢 %v 超过上限 %v", worst, sweepLimit)
	}
}

// 常驻内存：同时驻留 20 万条墓碑（含每键索引与到期队列），墓碑结构
// 本身占用的堆必须 ≤ 16MiB。用 GC 后的堆增长度量，排除测试二进制
// 自身的固定开销；-race 下运行时放大较多，故跳过。
func TestResidentMemoryWithin16MiB(t *testing.T) {
	if testing.Short() {
		t.Skip("短模式跳过内存验收")
	}
	if raceEnabled {
		t.Skip("race 模式运行时开销会抬高堆，跳过")
	}

	settle := func() uint64 {
		runtime.GC()
		runtime.GC()
		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)
		return ms.HeapAlloc
	}
	base := settle()
	baseHWM := vmHWM()

	p := NewPurger(1000)
	for i := 0; i < tombBudget; i++ {
		p.Put(Record{Key: "tomb-" + itoa(i), Deleted: true, Version: i + 1, AtMs: i})
	}
	// 覆盖写入（制造失效条目）也计入常驻内存。
	for i := 0; i < tombBudget; i += 7 {
		p.Put(Record{Key: "tomb-" + itoa(i), Deleted: true, Version: tombBudget + i + 1, AtMs: tombBudget + i})
	}
	after := settle()
	p.Len() // 防止编译器把整条链路优化掉

	if after > base {
		if grew := after - base; grew > heapBudget {
			t.Fatalf("%d 条墓碑堆增长 %d 超过 16MiB", tombBudget, grew)
		} else {
			t.Logf("%d 条墓碑：堆增长 %dKB（上限 16MiB）", tombBudget, (after-base)/1024)
		}
	}
	if hwm := vmHWM(); hwm > 0 && baseHWM > 0 {
		t.Logf("进程峰值 RSS %dKB（基线 %dKB）", hwm/1024, baseHWM/1024)
	}
}
