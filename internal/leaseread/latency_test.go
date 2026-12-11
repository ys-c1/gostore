package leaseread

import (
	"testing"
	"time"
)

// 包级 sink 防止编译器把判断调用整体优化掉。
var (
	judgmentSinkBool bool
	judgmentSinkStr  string
)

// nsPerOp 把一段循环的总耗时与迭代数换算成单次均值（浮点纳秒）。
func nsPerOp(elapsed time.Duration, iters int) float64 {
	return float64(elapsed.Nanoseconds()) / float64(iters)
}

// TestAcceptanceJudgmentLatencyUnder50Microseconds 验收：单次有效期判断
// 在 0.05 毫秒（50 微秒 = 50000ns）以内。判据本身只有整数比较，
// 单次为纳秒量级。按大批量计时取单次均值，避免共享宿主机上单次调度
// 抢占把样本放大；另测缓存闸门 LocalReadAt（map 查找 + RLock + 比较）
// 与最坏单次兜底，防止实现退化成线性扫描。
func TestAcceptanceJudgmentLatencyUnder50Microseconds(t *testing.T) {
	const iters = 300000
	const limit = 50 * time.Microsecond

	l := Lease{UntilMS: 1000, Leader: 1}
	start := time.Now()
	for i := 0; i < iters; i++ {
		// 混合有效期内/边界/已过输入，覆盖全部比较分支。
		judgmentSinkBool = Readable(l, 900+i%200)
	}
	elapsedReadable := time.Since(start)
	perReadable := elapsedReadable / iters
	t.Logf("Readable(ms) 单次均值 %.2f ns/op（门槛 50000ns）", nsPerOp(elapsedReadable, iters))
	if perReadable > limit {
		t.Fatalf("Readable 单次判断 %v 超过 0.05ms", perReadable)
	}

	const untilNS = incidentDeadlineNS
	start = time.Now()
	for i := 0; i < iters; i++ {
		judgmentSinkBool = ValidAtNS(untilNS, untilNS-1+int64(i%2))
	}
	elapsedValid := time.Since(start)
	perValidNS := elapsedValid / iters
	t.Logf("ValidAtNS 单次均值 %.2f ns/op（门槛 50000ns）", nsPerOp(elapsedValid, iters))
	if perValidNS > limit {
		t.Fatalf("ValidAtNS 单次判断 %v 超过 0.05ms", perValidNS)
	}

	// 缓存热路径闸门：RLock + map 查找 + 严格比较。
	c := NewLocalCache(LoadFunc(func(string) (string, int64, bool, error) {
		return "source-value", 1, false, nil
	}))
	c.PutAt("k", "cached-value", 1, untilNS)
	start = time.Now()
	for i := 0; i < iters; i++ {
		if v, _, ok := c.LocalReadAt("k", untilNS-1); ok {
			judgmentSinkStr = v
		}
	}
	elapsedGate := time.Since(start)
	perGate := elapsedGate / iters
	t.Logf("LocalReadAt 闸门单次均值 %.2f ns/op（门槛 50000ns）", nsPerOp(elapsedGate, iters))
	if perGate > limit {
		t.Fatalf("本地读闸门单次判断 %v 超过 0.05ms", perGate)
	}

	// 最坏单次只拦截数量级退化（阈值放宽到 1ms），不把调度抢占当失败。
	var worst time.Duration
	for i := 0; i < 20000; i++ {
		t0 := time.Now()
		judgmentSinkBool = ValidAtNS(untilNS, untilNS-1)
		if d := time.Since(t0); d > worst {
			worst = d
		}
	}
	t.Logf("ValidAtNS 最坏单次 %v（数量级兜底 1ms）", worst)
	if worst > time.Millisecond {
		t.Fatalf("最坏单次判断 %v 超过 1ms，疑似算法退化", worst)
	}
}

// TestJudgmentZeroAlloc 校验纯判据零堆分配，支撑极低单次延迟与内存约束。
func TestJudgmentZeroAlloc(t *testing.T) {
	l := Lease{UntilMS: 1000}
	if n := testing.AllocsPerRun(1000, func() {
		judgmentSinkBool = Readable(l, 999)
	}); n != 0 {
		t.Fatalf("Readable 每次分配 %v 次，要求 0", n)
	}
	if n := testing.AllocsPerRun(1000, func() {
		judgmentSinkBool = ValidAtNS(1_000_000_000, 999_999_999)
	}); n != 0 {
		t.Fatalf("ValidAtNS 每次分配 %v 次，要求 0", n)
	}
}

// BenchmarkReadable 是毫秒口径判断的基准。
func BenchmarkReadable(b *testing.B) {
	l := Lease{UntilMS: 1000}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		judgmentSinkBool = Readable(l, 999)
	}
}

// BenchmarkValidAtNS 是纳秒口径判断的基准。
func BenchmarkValidAtNS(b *testing.B) {
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		judgmentSinkBool = ValidAtNS(incidentDeadlineNS, incidentDeadlineNS-1)
	}
}

// BenchmarkLocalCacheGate 是完整本地读闸门（map+锁+比较）的基准。
func BenchmarkLocalCacheGate(b *testing.B) {
	c := NewLocalCache(nil) // 闸门路径不访问 Source
	c.PutAt("k", "cached-value", 1, incidentDeadlineNS)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		v, _, ok := c.LocalReadAt("k", incidentDeadlineNS-1)
		if ok {
			judgmentSinkStr = v
		}
	}
}
