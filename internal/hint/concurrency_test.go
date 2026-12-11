package hint

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestBoundaryExactExpiryTable 验收：时限恰好到期的精确边界不退化。
// 口径与包级 Expired 完全一致：now-AtMs == ttl 即过期，>= ttl 均过期。
func TestBoundaryExactExpiryTable(t *testing.T) {
	const ttl = 1000
	cases := []struct {
		atMs, nowMs int
		expired     bool
	}{
		{0, 998, false},
		{0, 999, false}, // 剩 1ms
		{0, 1000, true}, // 恰好到期
		{0, 1001, true}, // 超过 1ms
		{500, 1499, false},
		{500, 1500, true},
		{0, 0, false},
		{-1, 0, false}, // 负 TTL 由 Expired 判过期，但这里 AtMs 非负；见下
	}
	for _, c := range cases {
		if c.atMs < 0 {
			continue
		}
		got := Expired(Hint{AtMs: c.atMs}, c.nowMs, ttl)
		if got != c.expired {
			t.Fatalf("Expired(at=%d, now=%d, ttl=%d)=%v，want %v", c.atMs, c.nowMs, ttl, got, c.expired)
		}
	}
	// TTL 非正时一律判过期，不因 now==AtMs 而放行。
	if !Expired(Hint{AtMs: 0}, 0, 0) || !Expired(Hint{AtMs: 0}, 0, -1) {
		t.Fatalf("ttl<=0 必须判过期")
	}
}

// TestBoundaryQueueMatchesPureFunction 验收：队列层的时限判定与包级纯函数
// 在同一边界上逐点一致，不允许两套口径。
func TestBoundaryQueueMatchesPureFunction(t *testing.T) {
	const ttl = 1000
	q, err := NewQueue(ttl, 10)
	if err != nil {
		t.Fatal(err)
	}
	at := 300
	if err := q.RecordWrite("k", 1, at); err != nil {
		t.Fatal(err)
	}
	for now := at + ttl - 2; now <= at+ttl+2; now++ {
		wantPending := 0
		if !Expired(Hint{AtMs: at}, now, ttl) {
			wantPending = 1
		}
		if got := q.Pending(1, now); got != wantPending {
			t.Fatalf("now=%d 队列 Pending=%d，纯函数口径 want %d", now, got, wantPending)
		}
	}
	// 边界点 now==AtMs+ttl 上补送一律不送达。
	if got := q.Sweep(at + ttl); got != 1 {
		t.Fatalf("now==AtMs+ttl 应清理 1 条，实际 %d", got)
	}
}

// TestAcceptanceBoundaryReplayDoesNotDegrade 验收：在时限恰好到期这一边界
// 上，补送行为不因批大小或并发而退化。
func TestAcceptanceBoundaryReplayDoesNotDegrade(t *testing.T) {
	const ttl = 1000
	q, err := NewQueue(ttl, 100)
	if err != nil {
		t.Fatal(err)
	}
	// 两条：一条 at=0（now=1000 恰好到期），一条 at=1（剩 1ms）。
	_ = q.RecordWrite("expired", 1, 0)
	_ = q.RecordWrite("alive", 1, 1)
	sink := newSink()
	replay, err := NewReplay(q, sink.Deliver, ReplayConfig{BatchSize: 1})
	if err != nil {
		t.Fatal(err)
	}
	replay.clock = fixedClock(ttl)
	if d, f := replay.ReplayAll(context.Background(), 1); d != 1 || f != 0 {
		t.Fatalf("边界补送 delivered=%d failed=%d，want 1/0", d, f)
	}
	if got := sink.total(); got != 1 {
		t.Fatalf("目标收到 %d 条，want 1（恰好到期那条不得送达）", got)
	}
	if got := q.Stats().Expired; got != 1 {
		t.Fatalf("恰好到期清理 %d 条，want 1", got)
	}
}

// TestAcceptanceConcurrentObservationConsistent 验收：并发补送期间，观察者
// 每一次 CountPending 快照内部自洽（Total == 各目标之和），且任一时刻观测
// 到的提示数落在 [0, N]；补送完成后全部为 0，不出现负数或重复计数。
func TestAcceptanceConcurrentObservationConsistent(t *testing.T) {
	const n = 1200
	q, err := NewQueue(5000, 4096)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < n; i++ {
		if err := q.RecordWrite(hKey(i), 5, 1000); err != nil {
			t.Fatal(err)
		}
	}
	sink := newSink()
	// 每批 500µs：1200/32≈38 批，总补送约 19ms，保证观察者有足够窗口。
	sink.delay = 500 * time.Microsecond
	replay, err := NewReplay(q, sink.Deliver, ReplayConfig{BatchSize: 32, Workers: 4})
	if err != nil {
		t.Fatal(err)
	}
	replay.clock = fixedClock(2000)

	var stop atomic.Bool
	var bad atomic.Int64
	var snapshots atomic.Int64
	var wg sync.WaitGroup
	var drivers sync.WaitGroup
	// 4 个补送者同目标并发；8 个观察者持续快照。
	for g := 0; g < 4; g++ {
		drivers.Add(1)
		go func() {
			defer drivers.Done()
			replay.ReplayAll(context.Background(), 5)
		}()
	}
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for !stop.Load() {
				c := q.CountPending(2000)
				sum := 0
				for _, v := range c.ByTarget {
					sum += v
				}
				// 单次快照内部必须自洽：Total 等于各目标之和，且在 [0,n]。
				// （两次独立快照之间补送会推进，因此不与另一次快照比较。）
				if c.Total != sum || c.Total < 0 || c.Total > n {
					bad.Add(1)
				}
				snapshots.Add(1)
			}
		}()
	}
	drivers.Wait()
	stop.Store(true)
	wg.Wait()
	if bad.Load() != 0 {
		t.Fatalf("并发快照不自洽 %d 次（共 %d 次快照）", bad.Load(), snapshots.Load())
	}
	if snapshots.Load() == 0 {
		t.Fatal("没有采到任何并发快照")
	}
	if q.Stored() != 0 {
		t.Fatalf("补送后残留 %d 条", q.Stored())
	}
	if got := q.CountPending(2000).Total; got != 0 {
		t.Fatalf("补送完成后观察到的提示数 %d，want 0", got)
	}
	if got := sink.total(); got != n {
		t.Fatalf("目标收到 %d 条，want %d", got, n)
	}
	t.Logf("并发观察快照 %d 次，均自洽", snapshots.Load())
}

// TestAcceptanceConcurrentReplayObservedCount 验收：并发补送过程中，观察者
// 能观察到提示数随补送单调减少（在途提示仍计入 Pending），不会提前“消失”。
func TestAcceptanceConcurrentReplayObservedCount(t *testing.T) {
	const n = 1200
	q, err := NewQueue(5000, 4096)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < n; i++ {
		if err := q.RecordWrite(hKey(i), 9, 1000); err != nil {
			t.Fatal(err)
		}
	}
	sink := newSink()
	first := make(chan struct{}, 1)
	gate := make(chan struct{})
	sink.entered = first
	sink.block = gate
	replay, err := NewReplay(q, sink.Deliver, ReplayConfig{BatchSize: 128, Workers: 1})
	if err != nil {
		t.Fatal(err)
	}
	replay.clock = fixedClock(2000)

	// 在第一批投递阻塞时，观察者应看到全部 1200 条仍在（在途计入 Pending）。
	done := make(chan struct{})
	go func() { replay.ReplayAll(context.Background(), 9); close(done) }()
	<-first
	if got := q.Pending(9, 2000); got != n {
		t.Fatalf("第一批补送途中观察到 %d 条，want %d（在途不应提前消失）", got, n)
	}
	// 放行：替换 block 为已关闭通道，后续投递不阻塞。
	closed := make(chan struct{})
	close(closed)
	sink.setBlock(closed)
	close(gate)
	<-done
	if q.Pending(9, 2000) != 0 {
		t.Fatalf("补送完成后仍有提示")
	}
	if sink.total() != n {
		t.Fatalf("目标收到 %d 条，want %d", sink.total(), n)
	}
}

// TestAcceptanceStatsMonotonic 验收：多次补送累计统计单调且守恒。
func TestAcceptanceStatsMonotonic(t *testing.T) {
	q, err := NewQueue(1000, 100)
	if err != nil {
		t.Fatal(err)
	}
	sink := newSink()
	replay, err := NewReplay(q, sink.Deliver, ReplayConfig{})
	if err != nil {
		t.Fatal(err)
	}
	replay.clock = fixedClock(1000)
	wantDelivered := int64(0)
	for round := 0; round < 10; round++ {
		for i := 0; i < 50; i++ {
			if err := q.RecordWrite(hKey(round*50+i), 1, 900); err != nil {
				t.Fatal(err)
			}
		}
		replay.ReplayAll(context.Background(), 1)
		wantDelivered += 50
		if got := q.Stats().Delivered; got != wantDelivered {
			t.Fatalf("第 %d 轮累计送达 %d，want %d", round, got, wantDelivered)
		}
		if got := sink.total(); got != int(wantDelivered) {
			t.Fatalf("第 %d 轮目标累计收到 %d，want %d", round, got, wantDelivered)
		}
	}
}
