package hint

import (
	"context"
	"sync"
	"testing"
	"time"
)

// TestStartPeriodicReplayEventuallyDelivers 验收：后台周期补送最终送达全部提示。
func TestStartPeriodicReplayEventuallyDelivers(t *testing.T) {
	const n = 1200
	q, err := NewQueue(5000, 4096)
	if err != nil {
		t.Fatal(err)
	}
	sink := newSink()
	replay, err := NewReplay(q, sink.Deliver, ReplayConfig{BatchSize: 64})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	replay.Start(ctx, []int{3}, time.Millisecond)

	// 目标离线期间持续写入（模拟写入陆续发生）。
	for i := 0; i < n; i++ {
		if err := q.RecordWrite(hKey(i), 3, int(time.Now().UnixMilli())); err != nil {
			t.Fatal(err)
		}
	}
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if sink.total() >= n {
			break
		}
		time.Sleep(time.Millisecond)
	}
	cancel()
	replay.Close()
	if got := sink.total(); got != n {
		t.Fatalf("周期补送送达 %d 条，want %d", got, n)
	}
	if q.Stored() != 0 {
		t.Fatalf("残留 %d 条", q.Stored())
	}
}

// TestCloseIdempotentAndBlocksNewWork 验收：Close 幂等，关闭后补送不再接受。
func TestCloseIdempotentAndBlocksNewWork(t *testing.T) {
	q, _ := NewQueue(5000, 4096)
	sink := newSink()
	replay, err := NewReplay(q, sink.Deliver, ReplayConfig{})
	if err != nil {
		t.Fatal(err)
	}
	_ = q.RecordWrite("k", 3, 1000)
	replay.Close()
	replay.Close() // 幂等
	d, f := replay.ReplayAll(context.Background(), 3)
	if d != 0 || f != 0 {
		t.Fatalf("关闭后仍补送 delivered=%d failed=%d", d, f)
	}
	if q.Stored() != 1 {
		t.Fatalf("关闭后队列应保持原状，实际 %d", q.Stored())
	}
}

// TestCloseDuringStartNoWaitGroupRace 验收：Start 与 Close 并发不触发
// WaitGroup 误用（-race 下重复运行）。
func TestCloseDuringStartNoWaitGroupRace(t *testing.T) {
	for round := 0; round < 50; round++ {
		q, _ := NewQueue(5000, 64)
		sink := newSink()
		replay, err := NewReplay(q, sink.Deliver, ReplayConfig{})
		if err != nil {
			t.Fatal(err)
		}
		var wg sync.WaitGroup
		wg.Add(2)
		go func() { defer wg.Done(); replay.Start(context.Background(), []int{1}, time.Microsecond) }()
		go func() { defer wg.Done(); replay.Close() }()
		wg.Wait()
	}
}

// TestContextCancelStopsReplay 验收：ctx 取消会中止补送并回滚在途批次。
func TestContextCancelStopsReplay(t *testing.T) {
	q, _ := NewQueue(5000, 4096)
	for i := 0; i < 600; i++ {
		_ = q.RecordWrite(hKey(i), 3, 1000)
	}
	sink := newSink()
	sink.block = make(chan struct{}) // 永不放行，直到 ctx 取消
	replay, err := NewReplay(q, sink.Deliver, ReplayConfig{BatchSize: 100})
	if err != nil {
		t.Fatal(err)
	}
	replay.clock = fixedClock(2000)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Millisecond)
	defer cancel()
	d, f := replay.ReplayAll(ctx, 3)
	if d != 0 {
		t.Fatalf("取消后仍送达 %d 条", d)
	}
	if f != 100 {
		t.Fatalf("取消应回滚在途 100 条，实际 failed=%d", f)
	}
	// 回滚后提示仍在队列，可被后续无取消的补送取走。
	if got := q.Pending(3, 2000); got != 600 {
		t.Fatalf("回滚后存活 %d 条，want 600", got)
	}
}
