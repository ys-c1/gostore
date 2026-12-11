package lagmon

import (
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// 场景一：单次 2 秒抖动。抖动被孤立在正常采样之间，任何一次都凑不满
// 连续阈值，因此一小时内误报必须为 0。
func TestJitterZeroFalseAlarm(t *testing.T) {
	m := New(Config{LagLimitMs: 1000, Threshold: 3, IntervalMs: 10_000})

	// 模拟一小时：每 30 秒出现一次 2 秒抖动（原方案每小时误报 120 次的模式），
	// 共 120 个抖动样本，彼此之间隔着正常样本。
	at := 0
	for i := 0; i < 120; i++ {
		for k := 0; k < 2; k++ { // 两个正常采样
			if ev, ok := m.Observe(Sample{LagMs: 50, At: at}); ok {
				t.Fatalf("正常采样不应产生事件：%+v", ev)
			}
			at += 10_000
		}
		if ev, ok := m.Observe(Sample{LagMs: 2_050, At: at}); ok {
			t.Fatalf("单次抖动不应告警，第 %d 次抖动却产生事件：%+v", i+1, ev)
		}
		at += 10_000
	}

	snap := m.Snapshot()
	if snap.Alerting || snap.Stats.Alerts != 0 {
		t.Fatalf("一小时抖动后误报数应为 0，实际 alerts=%d alerting=%v", snap.Stats.Alerts, snap.Alerting)
	}
	if snap.Stats.Suppressed != 120 {
		t.Fatalf("120 次抖动应全部被抑制，实际 suppressed=%d", snap.Stats.Suppressed)
	}
	if m.Alerting() {
		t.Fatal("不应处于告警态")
	}
}

// 场景二：真实持续故障。采样全部超阈值，第 Threshold 个采样必告警，
// 默认 3 × 10 秒 = 30 秒，满足 2 分钟以内发现。
func TestRealFaultDetectedInTime(t *testing.T) {
	const interval = 10_000
	m := New(Config{LagLimitMs: 1000, Threshold: 3, IntervalMs: interval})

	var firedAt int
	for i := 1; i <= 10; i++ {
		ev, ok := m.Observe(Sample{LagMs: 5_000, At: i * interval})
		if i < 3 && ok {
			t.Fatalf("第 %d 个采样未达阈值不应告警", i)
		}
		if i == 3 {
			if !ok || ev.Type != EventAlert {
				t.Fatalf("第 3 个采样必须恰好告警，got ok=%v ev=%+v", ok, ev)
			}
			firedAt = ev.At
		}
		if i > 3 && ok {
			t.Fatalf("告警后第 %d 个采样不得重复告警", i)
		}
	}

	detect := DetectMs(3, interval)
	if detect != 30_000 {
		t.Fatalf("检测时延应为 30000ms：%d", detect)
	}
	if firedAt != 3*interval || detect > 120_000 {
		t.Fatalf("故障发现时间 %dms 超出 2 分钟预算", firedAt)
	}
	snap := m.Snapshot()
	if !snap.Alerting || snap.Streak != 3 || snap.Stats.Alerts != 1 {
		t.Fatalf("告警态快照错误：%+v", snap)
	}
}

// 边界：连续次数恰好等于阈值时触发且只触发一次；阈值前后均不退化。
func TestBoundaryExactlyThreshold(t *testing.T) {
	cases := []struct {
		name      string
		threshold int
	}{
		{"阈值1", 1},
		{"阈值3", 3},
		{"阈值5", 5},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			m := New(Config{LagLimitMs: 100, Threshold: tc.threshold, Window: tc.threshold})

			// 阈值前 threshold-1 次：不告警。
			for i := 1; i < tc.threshold; i++ {
				if _, ok := m.Observe(Sample{LagMs: 200, At: i}); ok {
					t.Fatalf("第 %d/%d 次不应告警", i, tc.threshold)
				}
				if s := m.Snapshot(); s.Streak != i || s.Alerting {
					t.Fatalf("连胜应为 %d 且未告警：%+v", i, s)
				}
			}

			// 恰好第 threshold 次：告警一次。
			ev, ok := m.Observe(Sample{LagMs: 200, At: tc.threshold})
			if !ok || ev.Type != EventAlert {
				t.Fatalf("恰好第 %d 次必须告警，got ok=%v ev=%+v", tc.threshold, ok, ev)
			}

			// 阈值之后任意多次：冻结、抑制、不重复告警。
			for i := 0; i < tc.threshold*3; i++ {
				if ev, ok := m.Observe(Sample{LagMs: 999, At: tc.threshold + 1 + i}); ok {
					t.Fatalf("告警态下不得重复告警，got %+v", ev)
				}
			}
			snap := m.Snapshot()
			if snap.Streak != tc.threshold {
				t.Fatalf("连胜应冻结在阈值 %d，实际 %d", tc.threshold, snap.Streak)
			}
			// 阈值前 threshold-1 个未达阈值的超阈值样本同样被抑制，
			// 加上告警态下 threshold*3 个持续超阈值样本。
			wantSuppressed := int64(tc.threshold - 1 + tc.threshold*3)
			if snap.Stats.Alerts != 1 || snap.Stats.Suppressed != wantSuppressed {
				t.Fatalf("告警 1 次、其余超阈值全部抑制，got %+v", snap.Stats)
			}

			// 一个正常采样：恰好一次恢复，连胜归零。
			ev, ok = m.Observe(Sample{LagMs: 0, At: 9999})
			if !ok || ev.Type != EventRecover {
				t.Fatalf("应产生一次恢复事件，got ok=%v ev=%+v", ok, ev)
			}
			if m.Alerting() || m.Snapshot().Streak != 0 {
				t.Fatal("恢复后应退出告警态且连胜归零")
			}

			// 再正常一个采样：无事件；重新凑满阈值可再次武装告警。
			if _, ok := m.Observe(Sample{LagMs: 0, At: 10000}); ok {
				t.Fatal("非告警态下的正常采样不应产生事件")
			}
			for i := 0; i < tc.threshold; i++ {
				m.Observe(Sample{LagMs: 200, At: 10001 + i})
			}
			if m.Snapshot().Stats.Alerts != 2 {
				t.Fatal("恢复后重新达阈值应能再次告警")
			}
		})
	}
}

// 环形窗口回绕不影响判定，快照始终按时间从旧到新且条数受窗口约束。
func TestRingWindowWrapAndSnapshot(t *testing.T) {
	m := New(Config{LagLimitMs: 100, Threshold: 2, Window: 3})
	for i := 1; i <= 10; i++ {
		m.Observe(Sample{LagMs: i, At: i})
	}
	dst := make([]Sample, 8) // 大于窗口
	n := m.SnapshotInto(dst)
	if n != 3 {
		t.Fatalf("窗口为 3 应只返回 3 条，实际 %d", n)
	}
	for i, s := range dst[:n] {
		wantAt := 8 + i
		if s.At != wantAt || s.LagMs != wantAt {
			t.Fatalf("快照第 %d 条应为 At=%d，got %+v", i, wantAt, s)
		}
	}

	small := make([]Sample, 2)
	n = m.SnapshotInto(small)
	if n != 2 || small[0].At != 8 || small[1].At != 9 {
		t.Fatalf("小缓冲区应取最近 2 条，got n=%d %+v", n, small)
	}
	if n := m.SnapshotInto(nil); n != 0 {
		t.Fatalf("nil 缓冲区应返回 0，got %d", n)
	}
}

// 默认值与夹取：零值配置补齐默认阈值与窗口，窗口不得小于阈值。
func TestConfigDefaultsAndClamping(t *testing.T) {
	m := New(Config{LagLimitMs: 100})
	s := m.Snapshot()
	if s.Threshold != 3 || s.Window != 128 {
		t.Fatalf("默认阈值 3、窗口 128，got %+v", s)
	}

	m2 := New(Config{LagLimitMs: 100, Threshold: 10, Window: 2})
	if s2 := m2.Snapshot(); s2.Window != 10 {
		t.Fatalf("窗口应夹取到不小于阈值，got %d", s2.Window)
	}
	for i := 0; i < 10; i++ {
		m2.Observe(Sample{LagMs: 200, At: i})
	}
	if !m2.Alerting() {
		t.Fatal("夹取后的窗口必须容纳完整连胜并正常告警")
	}
}

// 不设门限（LagLimitMs<=0）时任何采样都视为正常，永不告警。
func TestNoLimitNeverAlerts(t *testing.T) {
	m := New(Config{Threshold: 1})
	for i := 0; i < 100; i++ {
		if _, ok := m.Observe(Sample{LagMs: 1 << 30, At: i}); ok {
			t.Fatal("无门限监控不应产生任何事件")
		}
	}
	if m.Snapshot().Stats.Breaches != 0 || m.Alerting() {
		t.Fatal("无门限时不应有超阈值计数或告警态")
	}
}

// 并发复制：多个复制流并发录入同一监控器，多个观测者并发取快照。
// 每个采样在互斥锁内整体写入，快照必须始终对应某次完整 Observe 之后的
// 一致视图——槽位内容要么是合法采样，要么尚未写入，绝不允许撕裂；
// 全部采样一个不丢，统计口径守恒。
func TestConcurrentConsistency(t *testing.T) {
	m := New(Config{LagLimitMs: 500, Threshold: 4, Window: 64})
	var clock int64

	const writers = 8
	const perWriter = 5_000
	var writerWg, readerWg sync.WaitGroup
	for w := 0; w < writers; w++ {
		w := w
		writerWg.Add(1)
		go func() {
			defer writerWg.Done()
			for i := 0; i < perWriter; i++ {
				at := int(atomic.AddInt64(&clock, 1))
				// 偶数流大多正常、奇数流大多超阈值，制造交替连胜/中断。
				lag := 50
				if w%2 == 1 && i%3 != 0 {
					lag = 5_000
				}
				m.Observe(Sample{LagMs: lag, At: at})
			}
		}()
	}

	stop := make(chan struct{})
	for r := 0; r < 4; r++ {
		readerWg.Add(1)
		go func() {
			defer readerWg.Done()
			dst := make([]Sample, 64)
			for {
				select {
				case <-stop:
					return
				default:
				}
				n := m.SnapshotInto(dst)
				seen := make(map[int]struct{}, n)
				for _, s := range dst[:n] {
					// 撕裂检查：At 全局唯一，LagMs 只取两个合法值且与流类型自洽。
					if _, dup := seen[s.At]; dup {
						t.Errorf("快照出现重复 At=%d，环形读取越界或撕裂", s.At)
						return
					}
					seen[s.At] = struct{}{}
					if s.LagMs != 50 && s.LagMs != 5_000 {
						t.Errorf("快照内容撕裂：%+v", s)
						return
					}
				}
				_ = m.Snapshot()
			}
		}()
	}

	writerWg.Wait()
	close(stop)
	readerWg.Wait()

	snap := m.Snapshot()
	if snap.Stats.Samples != writers*perWriter {
		t.Fatalf("采样计数应守恒：want %d got %d", writers*perWriter, snap.Stats.Samples)
	}
	// 每次超阈值采样要么触发一次告警迁移，要么被抑制：Breaches = Alerts + Suppressed。
	if snap.Stats.Breaches != snap.Stats.Alerts+snap.Stats.Suppressed {
		t.Fatalf("计数不守恒：breaches=%d alerts=%d suppressed=%d",
			snap.Stats.Breaches, snap.Stats.Alerts, snap.Stats.Suppressed)
	}
	// 窗口里的 64 条采样 At 必须互不相同，证明并发写入没有互相覆盖半截数据。
	dst := make([]Sample, 64)
	n := m.SnapshotInto(dst)
	seen := make(map[int]struct{}, n)
	for _, s := range dst {
		if _, dup := seen[s.At]; dup {
			t.Fatalf("最终快照 At=%d 重复", s.At)
		}
		seen[s.At] = struct{}{}
	}
}

// 生产形态的扇入：多个并发复制流先汇聚到一个串行入口，再由该入口录入
// 同一个监控器。此形态下快照严格按观测时间有序，告警判定与单线程完全一致。
func TestFanInSerialization(t *testing.T) {
	m := New(Config{LagLimitMs: 100, Threshold: 3})
	type incoming struct {
		lag int
		at  int
	}
	ch := make(chan incoming, 128)

	const streams, perStream = 4, 2_000
	var prodWg sync.WaitGroup
	for s := 0; s < streams; s++ {
		prodWg.Add(1)
		go func(id int) {
			defer prodWg.Done()
			for i := 0; i < perStream; i++ {
				ch <- incoming{lag: 50 + (id*7+i)%900, at: id*perStream + i}
			}
		}(s)
	}
	go func() { prodWg.Wait(); close(ch) }()

	var all []incoming
	for in := range ch {
		ev, _ := m.Observe(Sample{LagMs: in.lag, At: in.at})
		// 告警只在连胜恰好等于阈值那一刻触发，与单线程状态机行为一致。
		if ev.Type == EventAlert && m.Snapshot().Streak != 3 {
			t.Fatal("告警时连胜必须恰好等于阈值")
		}
		if ev.Type == EventAlert && !m.Alerting() {
			t.Fatal("告警事件后必须处于告警态")
		}
		all = append(all, in)
	}
	if got := m.Snapshot().Stats.Samples; got != streams*perStream || len(all) != streams*perStream {
		t.Fatalf("扇入采样全部应被录入且计数守恒：got %d", got)
	}
	// 用无状态参考实现对同一份串行序列复核：末尾连胜必须一致。
	ss := make([]Sample, len(all))
	for i, in := range all {
		ss[i] = Sample{LagMs: in.lag, At: in.at}
	}
	if m.Alerting() && TrailingBreach(ss, 100) < 3 {
		t.Fatal("在线状态机与离线参考判定不一致")
	}
}

// 纯函数助手的表驱动测试。
func TestHelpers(t *testing.T) {
	if got := TrailingBreach([]Sample{{LagMs: 1}, {LagMs: 200}, {LagMs: 300}}, 100); got != 2 {
		t.Fatalf("末尾连胜应为 2：%d", got)
	}
	if got := TrailingBreach([]Sample{{LagMs: 200}, {LagMs: 1}, {LagMs: 300}, {LagMs: 1}}, 100); got != 0 {
		t.Fatalf("末尾被正常采样截断应为 0：%d", got)
	}
	if DetectMs(0, 1000) != 0 || DetectMs(3, 0) != 0 {
		t.Fatal("非法参数检测时延应为 0")
	}
	cases := []struct {
		interval, budget, want int
	}{
		{10_000, 120_000, 12},
		{10_000, 25_000, 2}, // 预算内可容纳 2 个间隔
		{10_000, 5_000, 1},  // 预算小于间隔：退化为 1
		{0, 120_000, 1},
	}
	for _, c := range cases {
		if got := ChooseThreshold(c.interval, c.budget); got != c.want {
			t.Fatalf("ChooseThreshold(%d,%d)=%d want %d", c.interval, c.budget, got, c.want)
		}
	}
	// 选出来的阈值必须真的满足发现时限预算。
	th := ChooseThreshold(10_000, 120_000)
	if DetectMs(th, 10_000) > 120_000 {
		t.Fatal("选出的阈值超出故障发现预算")
	}
}

// Observe 热路径零堆分配。
func TestObserveZeroAlloc(t *testing.T) {
	m := New(Config{LagLimitMs: 100, Threshold: 3})
	allocs := testing.AllocsPerRun(1000, func() {
		m.Observe(Sample{LagMs: 200, At: 1})
	})
	if allocs != 0 {
		t.Fatalf("Observe 必须零分配，实际 %.2f 次/调用", allocs)
	}
	dst := make([]Sample, 16)
	allocs = testing.AllocsPerRun(1000, func() {
		m.SnapshotInto(dst)
	})
	if allocs != 0 {
		t.Fatalf("SnapshotInto 必须零分配，实际 %.2f 次/调用", allocs)
	}
}

// 判定开销：单次 Observe 远低于 0.05 毫秒（50000ns）预算。
func TestObserveOverhead(t *testing.T) {
	m := New(Config{LagLimitMs: 100, Threshold: 3})
	const n = 200_000
	start := time.Now()
	for i := 0; i < n; i++ {
		m.Observe(Sample{LagMs: 200, At: i})
	}
	elapsed := time.Since(start)
	per := elapsed / n
	if per >= 50_000*time.Nanosecond {
		t.Fatalf("单次判定 %v，超出 0.05ms 预算", per)
	}
	t.Logf("单次判定开销：%v（预算 0.05ms，余量 %dx）", per, 50_000*time.Nanosecond/per)
}

// 常驻内存：只与窗口成正比，与累计采样数无关，且远低于 8MB。
func TestResidentMemory(t *testing.T) {
	m := New(Config{LagLimitMs: 100, Threshold: 3})
	before := m.RetainedBytes()
	if before >= 8<<20 {
		t.Fatalf("默认监控器常驻 %d 字节已超 8MB", before)
	}
	for i := 0; i < 1_000_000; i++ {
		m.Observe(Sample{LagMs: i % 2000, At: i})
	}
	after := m.RetainedBytes()
	if after != before {
		t.Fatalf("常驻内存不得随采样数增长：before=%d after=%d", before, after)
	}

	// 端到端堆验证：百万次 Observe 后强制 GC，存活集不应因历史累积而膨胀。
	var ms1, ms2 runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&ms1)
	m2 := New(Config{LagLimitMs: 100, Threshold: 3})
	for i := 0; i < 1_000_000; i++ {
		m2.Observe(Sample{LagMs: i, At: i})
	}
	runtime.GC()
	runtime.ReadMemStats(&ms2)
	if growth := int64(ms2.HeapAlloc) - int64(ms1.HeapAlloc); growth >= 4<<20 {
		t.Fatalf("百万次采样后堆增长 %d 字节，疑似历史累积", growth)
	}
	t.Logf("默认监控器常驻估算：%d 字节（预算 8MB）；百万采样堆增长 %d 字节",
		after, int64(ms2.HeapAlloc)-int64(ms1.HeapAlloc))
}

func BenchmarkObserve(b *testing.B) {
	m := New(Config{LagLimitMs: 100, Threshold: 3})
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		m.Observe(Sample{LagMs: 200, At: i})
	}
}

func BenchmarkSnapshotInto(b *testing.B) {
	m := New(Config{LagLimitMs: 100, Threshold: 3})
	for i := 0; i < 128; i++ {
		m.Observe(Sample{LagMs: 200, At: i})
	}
	dst := make([]Sample, 64)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		m.SnapshotInto(dst)
	}
}
