package merge

import (
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
)

// ---- 门 1/6：合并判定本身的边界语义 ---------------------------------------

func TestEvaluateBoundarySemantics(t *testing.T) {
	const defaultLimit = DefaultLimit // 1000
	cases := []struct {
		name         string
		limit        int
		a, b         Shard
		wantMerge    bool
		wantReason   string
		wantCombined int
	}{
		{"事故 600+600=1200 超上限", defaultLimit, Shard{ID: 1, Keys: 600}, Shard{ID: 2, Keys: 600}, false, ReasonOverLimit, 1200},
		{"超限一格 500+501=1001", defaultLimit, Shard{ID: 1, Keys: 500}, Shard{ID: 2, Keys: 501}, false, ReasonOverLimit, 1001},
		{"边界 500+500 恰好 1000 必须放行", defaultLimit, Shard{ID: 1, Keys: 500}, Shard{ID: 2, Keys: 500}, true, ReasonOK, 1000},
		{"边界 1000+0 恰好 1000 必须放行", defaultLimit, Shard{ID: 7, Keys: 1000}, Shard{ID: 8, Keys: 0}, true, ReasonOK, 1000},
		{"小分片 10+20=30", defaultLimit, Shard{ID: 1, Keys: 10}, Shard{ID: 2, Keys: 20}, true, ReasonOK, 30},
		{"同一分片 ID 拒绝", defaultLimit, Shard{ID: 1, Keys: 10}, Shard{ID: 1, Keys: 20}, false, ReasonSameShard, 30},
		{"上限为 0 判定不可用", 0, Shard{ID: 1, Keys: 10}, Shard{ID: 2, Keys: 20}, false, ReasonLimitInvalid, 30},
		{"上限为负判定不可用", -1, Shard{ID: 1, Keys: 10}, Shard{ID: 2, Keys: 20}, false, ReasonLimitInvalid, 30},
		{"负键数输入非法", defaultLimit, Shard{ID: 1, Keys: -1}, Shard{ID: 2, Keys: 20}, false, ReasonNegativeKeys, 19},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			d := Evaluate(tc.a, tc.b, tc.limit)
			if d.Merge != tc.wantMerge {
				t.Fatalf("Merge=%v want %v（reason=%s）", d.Merge, tc.wantMerge, d.Reason)
			}
			if d.Reason != tc.wantReason {
				t.Fatalf("Reason=%q want %q", d.Reason, tc.wantReason)
			}
			if d.Combined != tc.wantCombined {
				t.Fatalf("Combined=%d want %d", d.Combined, tc.wantCombined)
			}
			if got := ShouldMerge(tc.a, tc.b, tc.limit); got != tc.wantMerge {
				t.Fatalf("ShouldMerge=%v 与 Evaluate.Merge=%v 不一致", got, tc.wantMerge)
			}
		})
	}
}

// ---- 门 1+2：1200 事故复现对照 + 修复后 300 写零失败 ----------------------

func TestIncident1200BlockedAndBurst300ZeroFailures(t *testing.T) {
	const burst = IncidentWriteBurst // 300

	// 1) 包内共享的缺陷对照模型 NaiveMergeStore（cmd/store merge 演示也用它）
	//    必须在同一份事故形状上真实复现 300 次写失败，否则验收负载没有
	//    区分度（不是循环自证）。
	naive := NewNaiveMergeStore(DefaultLimit, 600, 600)
	if combined := naive.MergeUnchecked(); combined != IncidentCombinedKeys {
		t.Fatalf("缺陷合并后键数=%d want %d", combined, IncidentCombinedKeys)
	}
	for i := 0; i < burst; i++ {
		naive.Write(fmt.Sprintf("naive-post-%d", i))
	}
	if naive.WriteFailures != int64(burst) {
		t.Fatalf("对照模型应复现 %d 次写失败，实际 %d", burst, naive.WriteFailures)
	}
	if naive.WriteSuccess != 0 {
		t.Fatalf("超限分片上 %d 个全新键应全部被拒，实际成功 %d", burst, naive.WriteSuccess)
	}

	// 2) 生产 Manager 在完全相同的初始形状上：判定必须拒绝合并。
	m, err := NewIncidentManager(DefaultIncidentScenario())
	if err != nil {
		t.Fatal(err)
	}
	if d, err := m.DecidePair(1, 2); err != nil || d.Merge {
		t.Fatalf("1200>1000 必须判定不可合并：d=%+v err=%v", d, err)
	}
	rec := m.MergePair(1, 2)
	if rec.Merged {
		t.Fatalf("超上限组合不得合并：%+v", rec)
	}
	if rec.Decision != ReasonOverLimit || rec.Combined != 1200 {
		t.Fatalf("拒绝记录异常：%+v", rec)
	}
	if len(m.Merges()) != 0 || m.ShardCount() != 2 {
		t.Fatalf("拒绝后应保留两片且无成功合并：merges=%d shards=%d", len(m.Merges()), m.ShardCount())
	}
	if m.Count(1) != 600 || m.Count(2) != 600 {
		t.Fatalf("两片键数应保持 600/600：%d/%d", m.Count(1), m.Count(2))
	}

	// 3) 同样的 300 个后续写入走修复后的写入路径：零失败。
	var writeErrs int64
	for i := 0; i < burst; i++ {
		res, err := m.Write(fmt.Sprintf("fixed-post-%d", i))
		if err != nil {
			writeErrs++
			t.Errorf("第 %d 次写入返回错误：%v", i, err)
		}
		if !res.Added {
			t.Errorf("第 %d 个键应为新增", i)
		}
	}
	if writeErrs != 0 {
		t.Fatalf("修复路径写失败=%d，要求 0", writeErrs)
	}
	if got := m.TotalKeys(); got != 1200+burst {
		t.Fatalf("总键数=%d want 1500", got)
	}
	counts, total := m.Snapshot()
	if total != 1500 {
		t.Fatalf("快照总键数=%d want 1500", total)
	}
	for id, c := range counts {
		if c > DefaultLimit {
			t.Fatalf("分片 %d 键数 %d 超过上限 %d", id, c, DefaultLimit)
		}
	}
	// 首-fit 路由：300 个新键全部进入编号最小的有余量分片 1（600→900）。
	if counts[1] != 900 || counts[2] != 600 {
		t.Fatalf("路由分布异常：%v（want {1:900,2:600}）", counts)
	}
	// 写入后再次尝试合并 900+600=1500，仍必须拒绝；周期合并无收获。
	if rec := m.MergePair(1, 2); rec.Merged {
		t.Fatal("写入后合计 1500 仍不得合并")
	}
	if recs := m.RunMergeCycle(); len(recs) != 0 {
		t.Fatalf("不存在可合并对时周期应返回空，实际 %d 条", len(recs))
	}
	if err := m.CheckInvariants(); err != nil {
		t.Fatalf("不变量被破坏：%v", err)
	}
	st := m.Stats()
	if st.MergeRejected < 2 || st.Merges != 0 {
		t.Fatalf("统计异常：%+v", st)
	}
}

// ---- 门 5：合计恰好等于上限的边界不退化 -----------------------------------

func TestBoundaryExactlyLimitMergesAndWritesContinue(t *testing.T) {
	// 直接构造 500+500=1000 的边界两片，键前缀与断言一致。
	m, err := NewManager(DefaultLimit)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := m.SeedShardKeys(1, 500, "bd-a"); err != nil {
		t.Fatal(err)
	}
	if _, err := m.SeedShardKeys(2, 500, "bd-b"); err != nil {
		t.Fatal(err)
	}
	if !ShouldMerge(Shard{ID: 1, Keys: 500}, Shard{ID: 2, Keys: 500}, DefaultLimit) {
		t.Fatal("合计恰好等于上限 1000 时必须允许合并（<= 而非 <）")
	}
	rec := m.MergePair(1, 2)
	if !rec.Merged {
		t.Fatalf("边界组合应合并：%+v", rec)
	}
	if rec.Survivor != 1 || rec.Removed != 2 || rec.MovedKeys != 500 || rec.Combined != 1000 {
		t.Fatalf("合并记录异常：%+v", rec)
	}
	if m.Count(1) != 1000 || m.Count(2) != 0 || m.ShardCount() != 1 {
		t.Fatalf("合并后应为单分片恰好 1000 键：c1=%d c2=%d shards=%d", m.Count(1), m.Count(2), m.ShardCount())
	}
	if m.TotalKeys() != 1000 || !m.Has("bd-a-0") || !m.Has("bd-b-499") {
		t.Fatal("合并后键集合必须完整保留（两片键都在幸存分片）")
	}
	if err := m.CheckInvariants(); err != nil {
		t.Fatalf("边界合并后不变量破坏：%v", err)
	}

	// 合并片正好满额：后续 120 个写入不得失败，应扩容到新分片承接，
	// 而不是像事故路径那样拒绝。
	const post = 120
	for i := 0; i < post; i++ {
		res, err := m.Write(fmt.Sprintf("bd-post-%d", i))
		if err != nil {
			t.Fatalf("边界满片后第 %d 次写入失败：%v", i, err)
		}
		if res.ShardID == 1 {
			t.Fatalf("分片 1 已满 1000，新键不应再落入（key=bd-post-%d）", i)
		}
	}
	counts, _ := m.Snapshot()
	if counts[1] != 1000 {
		t.Fatalf("边界合并片必须保持恰好 1000：%d", counts[1])
	}
	if counts[3] != post {
		t.Fatalf("新分片 3 应承接 %d 键，实际 %d（counts=%v）", post, counts[3], counts)
	}
	for id, c := range counts {
		if c > DefaultLimit {
			t.Fatalf("分片 %d 超限：%d", id, c)
		}
	}
	if err := m.CheckInvariants(); err != nil {
		t.Fatalf("边界后续写入后不变量破坏：%v", err)
	}
}

// ---- 门 4：并发写入下观测到的键数一致 -------------------------------------

func TestConcurrentWritesObservedCountsConsistent(t *testing.T) {
	m, err := NewManager(DefaultLimit)
	if err != nil {
		t.Fatal(err)
	}
	const writers, per = 16, 250
	var wg sync.WaitGroup
	var writeErrs, violations atomic.Int64

	stop := make(chan struct{})
	var readerWG sync.WaitGroup
	for r := 0; r < 4; r++ {
		readerWG.Add(1)
		go func() {
			defer readerWG.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				counts, total := m.Snapshot() // 一次读锁内的一致瞬时视图
				sum := 0
				for _, c := range counts {
					if c < 0 || c > DefaultLimit {
						violations.Add(1)
					}
					sum += c
				}
				if sum != total {
					violations.Add(1)
				}
				runtime.Gosched()
			}
		}()
	}

	for g := 0; g < writers; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < per; i++ {
				if _, err := m.Write(fmt.Sprintf("cw-%d-%d", g, i)); err != nil {
					writeErrs.Add(1)
				}
			}
			if _, err := m.Write("cw-hot-shared"); err != nil { // 所有协程共写一个键
				writeErrs.Add(1)
			}
		}(g)
	}
	wg.Wait()
	close(stop)
	readerWG.Wait()

	if writeErrs.Load() != 0 {
		t.Fatalf("并发写入出现 %d 次错误", writeErrs.Load())
	}
	if violations.Load() != 0 {
		t.Fatalf("并发读观测到 %d 次计数不一致/超限", violations.Load())
	}
	want := writers*per + 1 // 4000 个互不相同键 + 1 个共享热键
	if got := m.TotalKeys(); got != want {
		t.Fatalf("并发写入后总键数=%d want %d（丢键或重复计数）", got, want)
	}
	if !m.Has("cw-hot-shared") {
		t.Fatal("共享热键缺失")
	}
	if err := m.CheckInvariants(); err != nil {
		t.Fatalf("并发写入后不变量破坏：%v", err)
	}
	counts, _ := m.Snapshot()
	// first-fit + 互斥路由：4001 键严格落成 1000/1000/1000/1000/1。
	wantCounts := map[int]int{1: 1000, 2: 1000, 3: 1000, 4: 1000, 5: 1}
	if fmt.Sprint(counts) != fmt.Sprint(wantCounts) {
		t.Fatalf("最终分布异常：%v want %v", counts, wantCounts)
	}
}

// ---- 并发合并风暴：真实并发 MergePair/RunMergeCycle 下不丢键、不超限 ------

func TestConcurrentMergeStormPreservesKeysAndCap(t *testing.T) {
	m, err := NewManager(DefaultLimit)
	if err != nil {
		t.Fatal(err)
	}
	const shards, perShard = 40, 20 // 800 键，40 个小分片
	for id := 1; id <= shards; id++ {
		if _, err := m.SeedShardKeys(id, perShard, fmt.Sprintf("storm-%d", id)); err != nil {
			t.Fatal(err)
		}
	}

	// 多 goroutine 并发跑合并周期；MergePair 内部用同一把锁做判定与搬迁，
	// 并发的重复合并请求只会得到 shard_missing/拒绝，不得产生脏状态。
	var wg sync.WaitGroup
	for w := 0; w < 6; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for round := 0; round < 25; round++ {
				m.RunMergeCycle()
			}
		}()
	}
	wg.Wait()
	final := m.RunMergeCycle() // 收敛到无对可并

	if err := m.CheckInvariants(); err != nil {
		t.Fatalf("并发合并后不变量破坏：%v", err)
	}
	if got := m.TotalKeys(); got != shards*perShard {
		t.Fatalf("合并后总键数=%d want %d（合并丢键/重复）", got, shards*perShard)
	}
	for id := 1; id <= shards; id++ {
		for i := 0; i < perShard; i++ {
			k := fmt.Sprintf("storm-%d-%d", id, i)
			if !m.Has(k) {
				t.Fatalf("合并后种子键 %q 丢失", k)
			}
		}
	}
	for _, c := range m.Counts() {
		if c > DefaultLimit {
			t.Fatalf("并发合并制造了超限分片：%d", c)
		}
	}
	merges := m.Merges()
	if len(merges) == 0 {
		t.Fatal("40 个 20 键小分片在并发合并风暴下应发生合并")
	}
	// 每次成功合并都必须满足合计<=上限且搬迁键数与被删分片计数一致。
	for _, rec := range merges {
		if !rec.Merged || rec.Combined > DefaultLimit || rec.MovedKeys <= 0 {
			t.Fatalf("非法合并记录：%+v", rec)
		}
	}
	t.Logf("并发合并风暴：并发期成功合并 %d 次，收敛周期再合并 %d 次，最终分片 %d 个",
		len(merges), len(final), m.ShardCount())
}

// ---- 门 3：合并判定时延 ≤ 0.05ms（50000ns）-------------------------------

var latencySink Decision

func TestDecisionLatencyUnder50Micros(t *testing.T) {
	a := Shard{ID: 1, Keys: 600}
	b := Shard{ID: 2, Keys: 600}
	for i := 0; i < 10000; i++ {
		latencySink = Evaluate(a, b, DefaultLimit)
	}
	st := MeasureLatency(50000, func() { latencySink = Evaluate(a, b, DefaultLimit) })
	batch := MeasureBatchLatency(1_000_000, func() { _ = ShouldMerge(a, b, DefaultLimit) })
	t.Logf("合并判定耗时 samples=%d min=%dns p50=%dns p95=%dns p99=%dns max=%dns mean=%.1fns 批量摊销=%.2fns/次（门限 %dns）",
		st.Samples, st.MinNs, st.P50Ns, st.P95Ns, st.P99Ns, st.MaxNs, st.MeanNs, batch, DecisionBudgetNs)
	if st.P99Ns > DecisionBudgetNs {
		t.Fatalf("合并判定 p99=%dns 超过 0.05ms（%dns）", st.P99Ns, DecisionBudgetNs)
	}
	if int64(st.MeanNs) > DecisionBudgetNs {
		t.Fatalf("合并判定 mean=%.1fns 超过 0.05ms", st.MeanNs)
	}
	if batch > float64(DecisionBudgetNs) {
		t.Fatalf("批量摊销 %.2fns 超过 0.05ms", batch)
	}
	if latencySink.Reason != ReasonOverLimit {
		t.Fatal("latency sink 未消费真实判定结果")
	}
}

// BenchmarkShouldMerge 供 `go test -bench=ShouldMerge -benchmem` 取单次开销。
func BenchmarkShouldMerge(b *testing.B) {
	a := Shard{ID: 1, Keys: 600}
	c := Shard{ID: 2, Keys: 600}
	var sink bool
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		sink = ShouldMerge(a, c, DefaultLimit)
	}
	if sink {
		b.Fatal("600+600=1200 必须为 false，编译器不应优化掉调用")
	}
}

// BenchmarkEvaluateBoundary 测量恰好等于上限的边界判定。
func BenchmarkEvaluateBoundary(b *testing.B) {
	a := Shard{ID: 1, Keys: 500}
	c := Shard{ID: 2, Keys: 500}
	var sink Decision
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		sink = Evaluate(a, c, DefaultLimit)
	}
	if !sink.Merge {
		b.Fatal("边界 1000 必须放行")
	}
}

// ---- 门 6：常驻内存 ≤ 16MB（测试进程口径；race 下跳过）-------------------

func TestResidentMemoryUnder16MB(t *testing.T) {
	if RaceEnabled {
		t.Skip("race 构建内存口径不同；16MB 门控由 cmd/mergeverify 非竞态驱动测量")
	}
	// 先跑一遍代表性负载，让内存读数包含真实工作集而非空进程基线。
	m, err := NewIncidentManager(DefaultIncidentScenario())
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < IncidentWriteBurst; i++ {
		if _, err := m.Write(fmt.Sprintf("mem-%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	if rec := m.MergePair(1, 2); rec.Merged {
		t.Fatalf("事故两片合计 1200，内存测试负载中的合并也必须被拒绝：%+v", rec)
	}
	runtime.GC()
	rss, hwm, err := ProcessMemory()
	if err != nil {
		t.Fatalf("读取进程内存失败，不能把缺失读数当作通过：%v", err)
	}
	t.Logf("常驻内存 RSS=%.2fMiB VmHWM=%.2fMiB（上限 16MiB）",
		float64(rss)/1048576, float64(hwm)/1048576)
	if hwm <= 0 {
		t.Fatal("VmHWM 读数为 0")
	}
	if hwm > MemoryLimitBytes {
		t.Fatalf("峰值常驻内存 %.2fMiB 超过 16MiB", float64(hwm)/1048576)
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
