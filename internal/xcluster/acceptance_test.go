package xcluster

import (
	"math/rand"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
)

// naiveArrivalStore 是题面缺陷的忠实复刻：同步记录按到达顺序无条件覆盖，
// 完全不看时钟。它只用于在测试里复现“后到的低时钟记录覆盖高时钟记录”，
// 不是生产实现，也不参与任何验收计数。
type naiveArrivalStore struct {
	mu              sync.Mutex
	cur             Record
	has             bool
	rollbacks       int64
	wrongOverwrites int64
}

func (s *naiveArrivalStore) apply(r Record) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.has {
		s.cur, s.has = r, true
		return false
	}
	regressed := r.Clock < s.cur.Clock
	if regressed {
		s.rollbacks++
		s.wrongOverwrites++
	}
	// 缺陷行为：谁后到谁覆盖。
	s.cur = r
	return regressed
}

func assertTraceMonotonic(t *testing.T, c *Cluster, key string) {
	t.Helper()
	last, have := 0, false
	for _, e := range c.Trace() {
		if e.Key != key {
			continue
		}
		if have && e.CommittedClock < last {
			t.Fatalf("决策轨迹中键 %s 的提交时钟从 %d 倒退到 %d（seq=%d）", key, last, e.CommittedClock, e.Seq)
		}
		last, have = e.CommittedClock, true
	}
}

// TestResolveClockOrderAndTieBreak 固定裁决规则：时钟优先、等时钟按 Origin。
func TestResolveClockOrderAndTieBreak(t *testing.T) {
	hi := Record{Key: "k", Origin: "c2", Clock: 10, Value: 99}
	lo := Record{Key: "k", Origin: "c1", Clock: 9, Value: 1}

	if got := Resolve(hi, lo); got != hi {
		t.Fatalf("高时钟记录应胜出（正向），got %+v", got)
	}
	if got := Resolve(lo, hi); got != hi {
		t.Fatalf("高时钟记录应胜出（反向，与参数顺序无关），got %+v", got)
	}
	if !Prefer(hi, lo) || Prefer(lo, hi) {
		t.Fatal("Prefer 必须与 Resolve 的全序结论一致")
	}

	e1 := Record{Key: "k", Origin: "c1", Clock: 7, Value: 1}
	e2 := Record{Key: "k", Origin: "c2", Clock: 7, Value: 2}
	if got := Resolve(e2, e1); got != e1 {
		t.Fatalf("等时钟应按 Origin 升序决胜且与调用顺序无关，got %+v want %+v", got, e1)
	}
	if got := Resolve(e1, e2); got != e1 {
		t.Fatalf("等时钟边界两次裁决必须指向同一记录，got %+v want %+v", got, e1)
	}
	if Compare(e1, e2) != 1 || Compare(e2, e1) != -1 {
		t.Fatal("Compare 在等时钟 Origin 不同时方向错误")
	}
	if got := Resolve(e1, e1); got != e1 {
		t.Fatal("同序记录应返回该记录本身")
	}
	if SameOrigin(e1, Record{Key: "x", Origin: "c1"}) != true {
		t.Fatal("SameOrigin 行为被破坏")
	}
}

// TestIncident300Rounds 先用忠实的“后到覆盖”对照模型在同一事故时序上
// 复现 300 次回滚，再要求修复后的引擎在完全相同的负载下零回滚、
// 每轮都保留时钟更大的记录。
func TestIncident300Rounds(t *testing.T) {
	const n = 300
	rounds := BuildIncidentRounds(n, "c1", "c2", "k")

	naive := &naiveArrivalStore{}
	for _, rd := range rounds {
		naive.apply(rd.High) // 高时钟先到
		naive.apply(rd.Low)  // 低时钟后到（事故时序）
	}
	if naive.rollbacks != int64(n) {
		t.Fatalf("对照模型应在事故时序上复现 %d 次回滚，实际 %d，场景本身不成立", n, naive.rollbacks)
	}

	c := NewCluster("sync-ingress")
	for _, rd := range rounds {
		c.Apply(rd.High)
		d := c.Apply(rd.Low)
		if d.Action != ActionRejectedStale {
			t.Fatalf("第 %d 轮迟到的低时钟记录应被拒绝，action=%s", rd.Index, d.Action)
		}
		got, ok := c.Get("k")
		if !ok {
			t.Fatalf("第 %d 轮后键 k 缺失", rd.Index)
		}
		if got != rd.High {
			t.Fatalf("第 %d 轮后应保留高时钟记录 %+v，实际 %+v", rd.Index, rd.High, got)
		}
	}

	st := c.Stats()
	if st.WrongOverwrites != 0 || st.Rollbacks != 0 {
		t.Fatalf("修复后错误覆盖/回滚必须为 0：%+v", st)
	}
	if st.RejectedStale != int64(n) {
		t.Fatalf("应拒绝 %d 条迟到旧记录，实际 %d", n, st.RejectedStale)
	}
	if st.AppliedNewer != int64(n-1) || st.Inserts != 1 {
		t.Fatalf("应有 1 次插入与 %d 次高时钟更新（首轮 High 走插入），实际 %+v", n-1, st)
	}
	assertTraceMonotonic(t, c, "k")
}

// TestRandomizedArrivalOrder 用固定种子打乱每轮两条记录的到达顺序，
// 修复引擎在任意排列下都收敛到高时钟记录；对照模型在乱序下确实会
// 产生回滚，证明检查不是按固定顺序写死的。
func TestRandomizedArrivalOrder(t *testing.T) {
	const rounds = 300
	rng := rand.New(rand.NewSource(20261212))
	all := BuildIncidentRounds(rounds, "c1", "c2", "k")

	naive := &naiveArrivalStore{}
	c := NewCluster("random-ingress")
	for _, rd := range all {
		first, second := rd.High, rd.Low
		if rng.Intn(2) == 0 {
			first, second = rd.Low, rd.High
		}
		naive.apply(first)
		naive.apply(second)

		c.Apply(first)
		c.Apply(second)
		got, _ := c.Get("k")
		if got != rd.High {
			t.Fatalf("第 %d 轮乱序后应保留 %+v，实际 %+v", rd.Index, rd.High, got)
		}
	}
	if naive.rollbacks <= 0 {
		t.Fatal("随机乱序负载下对照模型应观测到回滚，否则场景没有区分度")
	}
	st := c.Stats()
	if st.Rollbacks != 0 || st.WrongOverwrites != 0 {
		t.Fatalf("乱序同步下仍必须零回滚：%+v", st)
	}
	assertTraceMonotonic(t, c, "k")
	t.Logf("随机乱序对照模型回滚=%d（修复引擎=0）", naive.rollbacks)
}

// TestTwoClustersConverge 模拟两个集群各自先写本地记录，再双向同步
// 对方记录；300 轮后两个集群必须持有同一条时钟最新记录。
func TestTwoClustersConverge(t *testing.T) {
	rounds := BuildIncidentRounds(300, "c1", "c2", "k")
	a := NewCluster("c1")
	b := NewCluster("c2")

	for _, rd := range rounds {
		a.Apply(rd.A)
		b.Apply(rd.B)
		// 双向交叉同步，顺序固定为 a 收 B、b 收 A。
		a.Apply(rd.B)
		b.Apply(rd.A)

		ra, _ := a.Get("k")
		rb, _ := b.Get("k")
		if ra != rd.High || rb != rd.High {
			t.Fatalf("第 %d 轮后未收敛到高时钟记录：a=%+v b=%+v want=%+v", rd.Index, ra, rb, rd.High)
		}
		if ra != rb {
			t.Fatalf("第 %d 轮后两集群记录不一致：%+v vs %+v", rd.Index, ra, rb)
		}
	}

	for _, cl := range []*Cluster{a, b} {
		st := cl.Stats()
		if st.Rollbacks != 0 || st.WrongOverwrites != 0 {
			t.Fatalf("集群 %s 出现回滚：%+v", cl.Origin(), st)
		}
	}
}

// TestEqualClockBoundary 覆盖题面点名的等时钟边界：同一轮两条记录
// 时钟相等、值不同。对每种到达顺序、每个同步方向都必须收敛到
// Origin 字典序较小的同一条记录，不退化、不摇摆。
func TestEqualClockBoundary(t *testing.T) {
	const n = 300
	rounds := BuildEqualClockRounds(n, "c1", "c2", "k")
	want := rounds[0].High
	if want.Origin != "c1" {
		t.Fatalf("测试前置错误：等时钟胜者应为 Origin=c1，got %+v", want)
	}

	for _, rd := range rounds {
		orders := [][2]Record{{rd.A, rd.B}, {rd.B, rd.A}}
		for oi, ord := range orders {
			c := NewCluster("ingress")
			c.Apply(ord[0])
			c.Apply(ord[1])
			got, _ := c.Get("k")
			if got != rd.High {
				t.Fatalf("第 %d 轮顺序%d：等时钟边界应得 %+v，实际 %+v", rd.Index, oi, rd.High, got)
			}
		}

		a := NewCluster("c1")
		b := NewCluster("c2")
		a.Apply(rd.A)
		b.Apply(rd.B)
		a.Apply(rd.B)
		b.Apply(rd.A)
		ra, _ := a.Get("k")
		rb, _ := b.Get("k")
		if ra != rd.High || rb != rd.High || ra != rb {
			t.Fatalf("第 %d 轮双向等时钟同步未收敛：a=%+v b=%+v want=%+v", rd.Index, ra, rb, rd.High)
		}
	}
}

// TestConcurrentEqualClockBoundary 在并发 Apply 下反复打等时钟边界，
// 供 -race 检测，并验证并发交错下仍然确定性收敛。
func TestConcurrentEqualClockBoundary(t *testing.T) {
	rounds := BuildEqualClockRounds(300, "c1", "c2", "k")
	a := NewCluster("c1")
	b := NewCluster("c2")

	for _, rd := range rounds {
		var gw sync.WaitGroup
		for _, cl := range []*Cluster{a, b} {
			for _, r := range []Record{rd.A, rd.B} {
				gw.Add(1)
				go func(cl *Cluster, r Record) {
					defer gw.Done()
					cl.Apply(r)
				}(cl, r)
			}
		}
		gw.Wait()

		ra, _ := a.Get("k")
		rb, _ := b.Get("k")
		if ra != rd.High || rb != rd.High {
			t.Fatalf("第 %d 轮并发等时钟同步未收敛：a=%+v b=%+v want=%+v", rd.Index, ra, rb, rd.High)
		}
	}
	for _, cl := range []*Cluster{a, b} {
		if st := cl.Stats(); st.Rollbacks != 0 || st.WrongOverwrites != 0 {
			t.Fatalf("集群 %s 并发边界演练出现回滚：%+v", cl.Origin(), st)
		}
	}
}

// TestConcurrentSyncObservesConsistentClocks 在 300 轮并发同步风暴中
// 让多个读协程持续观测同一个键：任何读都不应看到时钟比自己上一次
// 观测到的更低；风暴结束后最终值必须是每轮的高时钟记录。
func TestConcurrentSyncObservesConsistentClocks(t *testing.T) {
	const rounds = 300
	all := BuildIncidentRounds(rounds, "c1", "c2", "k")
	c := NewCluster("c1")

	stop := make(chan struct{})
	var readerWG sync.WaitGroup
	var observedRegressions atomic.Int64
	for i := 0; i < 4; i++ {
		readerWG.Add(1)
		go func() {
			defer readerWG.Done()
			last := -1
			for {
				select {
				case <-stop:
					return
				default:
				}
				if rec, ok := c.Get("k"); ok && rec.Clock < last {
					observedRegressions.Add(1)
				}
				if rec, ok := c.Get("k"); ok && rec.Clock > last {
					last = rec.Clock
				}
				runtime.Gosched()
			}
		}()
	}

	for _, rd := range all {
		var gw sync.WaitGroup
		gw.Add(2)
		go func() { defer gw.Done(); c.Apply(rd.High) }()
		go func() { defer gw.Done(); c.Apply(rd.Low) }()
		gw.Wait()

		got, _ := c.Get("k")
		if got != rd.High {
			t.Fatalf("第 %d 轮并发同步后应保留 %+v，实际 %+v", rd.Index, rd.High, got)
		}
	}
	close(stop)
	readerWG.Wait()

	if n := observedRegressions.Load(); n != 0 {
		t.Fatalf("并发读观测到 %d 次时钟倒退", n)
	}
	st := c.Stats()
	if st.Rollbacks != 0 || st.WrongOverwrites != 0 {
		t.Fatalf("并发同步后出现回滚：%+v", st)
	}
	assertTraceMonotonic(t, c, "k")
}

// TestDecisionLatencyUnder100Micros 把题面 0.1 毫秒（100000ns）作为
// p99 硬门限，逐次计时真实的 Decide 裁决。纯整数比较的实际耗时在
// 百纳秒量级，门限有数百倍余量，不会因共享宿主的调度抖动误报。
var latencySink Record

func TestDecisionLatencyUnder100Micros(t *testing.T) {
	ra := Record{Key: "k", Origin: "c1", Clock: 1 << 30, Value: 1}
	rb := Record{Key: "k", Origin: "c2", Clock: 1<<30 - 1, Value: 2}
	for i := 0; i < 10000; i++ {
		latencySink = Decide(ra, rb)
	}
	st := MeasureLatency(50000, func() { latencySink = Decide(ra, rb) })
	t.Logf("同步决策耗时 samples=%d min=%dns p50=%dns p95=%dns p99=%dns max=%dns mean=%.1fns",
		st.Samples, st.MinNs, st.P50Ns, st.P95Ns, st.P99Ns, st.MaxNs, st.MeanNs)
	if st.P99Ns > 100_000 {
		t.Fatalf("同步决策 p99=%dns 超过 0.1 毫秒（100000ns）", st.P99Ns)
	}
	if latencySink.Clock != ra.Clock {
		t.Fatal("latency sink 未消费裁决结果")
	}
}

// TestResidentMemoryUnder32MB 直接读取本测试进程的真实 RSS 高水位。
// race 构建下检测器自身占用另一个口径，跳过并由驱动在非竞态下测量。
func TestResidentMemoryUnder32MB(t *testing.T) {
	if RaceEnabled {
		t.Skip("race 构建内存口径不同；32MB 门控由 cmd/xsyncverify 非竞态驱动执行")
	}
	rss, hwm, err := ProcessMemory()
	if err != nil {
		t.Fatalf("读取进程内存失败，不能把缺失读数当作通过：%v", err)
	}
	const limit = int64(32 << 20)
	t.Logf("常驻内存 RSS=%.2fMiB VmHWM=%.2fMiB（上限 32MiB）",
		float64(rss)/1048576, float64(hwm)/1048576)
	if hwm <= 0 {
		t.Fatal("VmHWM 读数为 0")
	}
	if hwm > limit {
		t.Fatalf("峰值常驻内存 %.2fMiB 超过 32MiB", float64(hwm)/1048576)
	}
}

func TestProcessMemoryReaderWorks(t *testing.T) {
	if RaceEnabled {
		t.Skip("race 构建下同样验证 proc 读取意义不大")
	}
	rss, hwm, err := ProcessMemory()
	if err != nil {
		t.Fatal(err)
	}
	if rss <= 0 || hwm <= 0 || hwm < rss {
		t.Fatalf("内存读数不合理 rss=%d hwm=%d", rss, hwm)
	}
}

// BenchmarkDecide 供 `go test -bench=Decide -benchmem` 取单次裁决开销。
func BenchmarkDecide(b *testing.B) {
	ra := Record{Key: "k", Origin: "c1", Clock: 1 << 30, Value: 1}
	rb := Record{Key: "k", Origin: "c2", Clock: 1<<30 - 1, Value: 2}
	var sink Record
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		sink = Decide(ra, rb)
	}
	if sink.Clock == 0 {
		b.Fatal("compiler eliminated Decide")
	}
}
