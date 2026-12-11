package readindex

import (
	"errors"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestScenarioNotCaughtUpMustWait 复现题面场景：读索引已推进到 1200，
// 本地只应用到 900，读请求必须等待，绝不能读到那 300 条未应用数据。
func TestScenarioNotCaughtUpMustWait(t *testing.T) {
	g := New()
	g.Advance(900)

	called := false
	res, err := g.Read(1200, 20*time.Millisecond, func(applied int64) int {
		called = true
		return 1200 // 若被调用就会把 900 之后的 300 条读出去
	})
	if !errors.Is(err, ErrNotCaughtUp) {
		t.Fatalf("未追平应等待到超时并返回 ErrNotCaughtUp，实际 err=%v", err)
	}
	if called {
		t.Fatal("未追平绝不能调用读取函数")
	}
	if res.Rows != 0 {
		t.Fatalf("未追平时读到未应用数据必须为 0 条，实际 %d", res.Rows)
	}
	if res.Applied != 900 {
		t.Fatalf("判定时的应用位置应为 900，实际 %d", res.Applied)
	}
	if st := g.Stats(); st.Waited != 1 || st.TimedOut != 1 || st.Served != 0 {
		t.Fatalf("计数错误 %+v", st)
	}
}

// TestCatchUpUnblocksRead 应用位置追平后，挂起的读立即被唤醒并读到数据，
// 返回的应用位置恰为追平后的值。
func TestCatchUpUnblocksRead(t *testing.T) {
	g := New()
	g.Advance(900)

	done := make(chan ReadResult, 1)
	errc := make(chan error, 1)
	go func() {
		res, err := g.Read(1200, time.Second, func(applied int64) int {
			if applied < 1200 {
				t.Errorf("读取函数拿到的应用位置 %d 未追平 1200", applied)
			}
			return int(applied) // 读到 applied 条已应用数据
		})
		done <- res
		errc <- err
	}()

	// 等到确实有等待者挂起后再推进，验证唤醒而不是靠轮询。
	waitForWaiters(t, g, 1)
	g.Advance(1199)
	select {
	case err := <-errc:
		t.Fatalf("推进到 1199 不应唤醒读 1200 的请求：%v", err)
	case <-time.After(10 * time.Millisecond):
	}
	g.Advance(1200)

	select {
	case err := <-errc:
		if err != nil {
			t.Fatalf("追平后应成功：%v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("追平后应在超时前被唤醒")
	}
	res := <-done
	if res.Rows != 1200 || res.Applied != 1200 || res.ReadIndex != 1200 {
		t.Fatalf("结果不对：%+v", res)
	}
	if st := g.Stats(); st.Waited != 1 || st.Served != 1 || st.TimedOut != 0 {
		t.Fatalf("计数错误 %+v", st)
	}
}

// TestBoundaryAppliedEqualsReadIndex 应用位置恰好等于读索引这一边界
// 必须立即可读，不等待、不挂起；再前进一条同样可读。
func TestBoundaryAppliedEqualsReadIndex(t *testing.T) {
	g := New()
	g.Advance(900)

	if !g.CaughtUp(900) {
		t.Fatal("Applied == ReadIndex 应判为已追平")
	}
	called := 0
	for _, ri := range []int64{0, 1, 899, 900} {
		res, err := g.Read(ri, 0, func(applied int64) int { called++; return 1 })
		if err != nil || res.Rows != 1 {
			t.Fatalf("读索引 %d 在 Applied=900 时应立即返回：%+v %v", ri, res, err)
		}
	}
	if called != 4 {
		t.Fatalf("边界上读取函数应被调用 4 次，实际 %d", called)
	}
	if st := g.Stats(); st.Waited != 0 {
		t.Fatalf("边界上不应挂起等待，%+v", st)
	}

	g.Advance(901)
	if _, err := g.Read(901, 0, func(int64) int { return 1 }); err != nil {
		t.Fatalf("越过边界一条也应立即可读：%v", err)
	}
}

// TestNoUnappliedRows 用“已应用日志”模型验证：任何成功返回都不含
// 读索引之后的数据，读到未应用数据的条数恒为 0。
func TestNoUnappliedRows(t *testing.T) {
	// store 保存已应用的行数；读函数只能看到判定时刻的已应用前缀。
	store := func(applied int64) int { return int(applied) }

	g := New()
	g.Advance(900)

	// 未追平：等待超时，行数为 0。
	res, err := g.Read(1200, 5*time.Millisecond, store)
	if !errors.Is(err, ErrNotCaughtUp) || res.Rows != 0 {
		t.Fatalf("未追平结果必须为零行：%+v %v", res, err)
	}

	// 并发推进与读取：每次成功读到的行数都等于其应用位置，且不小于读索引。
	var wg sync.WaitGroup
	var bad atomic.Int64
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for ri := int64(0); ri <= 1500; ri += 50 {
				r, err := g.Read(ri, 50*time.Millisecond, store)
				if err != nil {
					continue // 未追平且超时：不算读到数据
				}
				if int64(r.Rows) != r.Applied || r.Applied < ri || r.Rows < 0 {
					bad.Add(1)
				}
			}
		}()
	}
	for to := int64(950); to <= 1500; to += 10 {
		g.Advance(to)
	}
	wg.Wait()
	if bad.Load() != 0 {
		t.Fatalf("有 %d 次成功读包含了未应用数据", bad.Load())
	}
	if g.Applied() != 1500 {
		t.Fatalf("应用位置应到 1500，实际 %d", g.Applied())
	}
}

// TestAdvanceMonotonic 应用位置只前进不后退。
func TestAdvanceMonotonic(t *testing.T) {
	g := New()
	if !g.Advance(10) || g.Advance(10) || g.Advance(9) || g.Advance(-1) {
		t.Fatal("只应接受严格更高的非负位置")
	}
	if g.Applied() != 10 {
		t.Fatalf("应用位置应为 10，实际 %d", g.Applied())
	}
	if g.CaughtUp(-1) {
		t.Fatal("非法读索引不应判为已追平")
	}
	if _, err := g.Read(-1, 0, func(int64) int { return 1 }); !errors.Is(err, ErrBadIndex) {
		t.Fatalf("负读索引应返回 ErrBadIndex，实际 %v", err)
	}
}

// TestConcurrentConsistency 并发读观测到的索引一致：观察到的应用位置
// 单调不减，且成功返回时必不小于自己的读索引；并发推进时无竞态。
func TestConcurrentConsistency(t *testing.T) {
	g := New()
	const readers, rounds = 64, 200
	var wg sync.WaitGroup
	var violation atomic.Int64
	last := make([]int64, readers)

	for i := 0; i < readers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			var prev int64 = -1
			for j := 0; j < rounds; j++ {
				ri := int64((idx*rounds + j) % 2000)
				if g.CaughtUp(ri) {
					seen := g.Applied()
					if seen < ri {
						violation.Add(1)
					}
					if seen < prev {
						violation.Add(1) // 读侧观察到的应用位置回退
					}
					prev = seen
					last[idx] = seen
				}
			}
		}(i)
	}

	stop := make(chan struct{})
	var awg sync.WaitGroup
	awg.Add(1)
	go func() {
		defer awg.Done()
		for to := int64(1); to <= 2000; to++ {
			g.Advance(to)
			if to%100 == 0 {
				runtime.Gosched()
			}
		}
		close(stop)
	}()
	wg.Wait()
	<-stop
	awg.Wait()

	if violation.Load() != 0 {
		t.Fatalf("并发读观测到 %d 次索引不一致", violation.Load())
	}
	if g.Applied() != 2000 {
		t.Fatalf("应用位置应为 2000，实际 %d", g.Applied())
	}
}

// TestWaitJudgmentLatency 等待判定（已追平的常路径）平均耗时必须在
// 0.05 毫秒（50µs）以内。
func TestWaitJudgmentLatency(t *testing.T) {
	g := New()
	g.Advance(2000)

	const n = 200000
	for i := 0; i < 1000; i++ { // 预热
		g.CaughtUp(2000)
	}
	start := time.Now()
	for i := 0; i < n; i++ {
		if !g.CaughtUp(2000) {
			t.Fatal("应判为已追平")
		}
	}
	avg := time.Since(start) / n
	if avg >= 50*time.Microsecond {
		t.Fatalf("单次等待判定平均 %s，超过 0.05ms 上限", avg)
	}
	t.Logf("单次等待判定平均 %s（上限 0.05ms）", avg)
}

// TestReadFastPathLatency 完整快速读路径（判定 + 读取 + 计数）平均
// 开销同样在 0.05 毫秒以内。
func TestReadFastPathLatency(t *testing.T) {
	g := New()
	g.Advance(2000)
	fn := func(applied int64) int { return int(applied) }

	const n = 50000
	for i := 0; i < 500; i++ {
		if _, err := g.Read(1200, 0, fn); err != nil {
			t.Fatal(err)
		}
	}
	start := time.Now()
	for i := 0; i < n; i++ {
		res, err := g.Read(1200, 0, fn)
		if err != nil || res.Rows != 2000 {
			t.Fatalf("快速路径结果不对：%+v %v", res, err)
		}
	}
	avg := time.Since(start) / n
	if avg >= 50*time.Microsecond {
		t.Fatalf("单次读判定平均 %s，超过 0.05ms 上限", avg)
	}
	t.Logf("单次读判定平均 %s（上限 0.05ms）", avg)
}

// TestMemoryFootprint 等待门的常驻内存必须在 16MB 以内。
// 大量推进、读取与超时等待后，堆增量仍远小于上限；等待者通道
// 在所有等待结束后被回收，不随请求量增长。
func TestMemoryFootprint(t *testing.T) {
	g := New()

	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)

	var sink int64
	for to := int64(1); to <= 200000; to++ {
		g.Advance(to)
		if to%1000 == 0 {
			res, err := g.Read(to, 0, func(applied int64) int { return int(applied) })
			if err != nil {
				t.Fatal(err)
			}
			sink += int64(res.Rows)
		}
	}
	// 一批会超时的等待，验证等待者资源不累积。
	var wg sync.WaitGroup
	for i := 0; i < 2000; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := g.Read(1_000_000, 100*time.Microsecond, func(int64) int { return 1 }); !errors.Is(err, ErrNotCaughtUp) {
				t.Errorf("应超时，实际 %v", err)
			}
		}()
	}
	wg.Wait()

	runtime.GC()
	runtime.ReadMemStats(&after)
	heap := int64(after.HeapInuse) - int64(before.HeapInuse)
	const limit = int64(16 << 20)
	if heap >= limit {
		t.Fatalf("等待门堆占用 %d 字节，超过 16MB", heap)
	}
	if sink == 0 {
		t.Fatal("unreachable")
	}
	// 等待结束后不应残留广播通道。
	g.mu.Lock()
	waiters, ch := g.waiters, g.ch
	g.mu.Unlock()
	if waiters != 0 || ch != nil {
		t.Fatalf("等待者未完全回收：waiters=%d ch=%v", waiters, ch)
	}
	if st := g.Stats(); st.MaxWaiters <= 0 {
		t.Fatalf("应记录等待者峰值，%+v", st)
	}
	t.Logf("等待门堆占用 %d 字节（上限 16MB）", heap)
}

// waitForWaiters 等待门内等待者数量达到 n，避免用轮询猜测挂起时机。
func waitForWaiters(t *testing.T, g *Gate, n int) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		g.mu.Lock()
		got := g.waiters
		g.mu.Unlock()
		if got >= n {
			return
		}
		runtime.Gosched()
	}
	t.Fatalf("等待 %d 个等待者超时", n)
}

func BenchmarkCaughtUp(b *testing.B) {
	g := New()
	g.Advance(1 << 40)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if !g.CaughtUp(1200) {
			b.Fatal("caught up")
		}
	}
}

func BenchmarkReadFastPath(b *testing.B) {
	g := New()
	g.Advance(1 << 40)
	fn := func(applied int64) int { return int(applied) }
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := g.Read(1200, 0, fn); err != nil {
			b.Fatal(err)
		}
	}
}
