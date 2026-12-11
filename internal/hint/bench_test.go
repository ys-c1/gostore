package hint

import (
	"context"
	"fmt"
	"testing"
)

// BenchmarkExpired 量单次时限判定成本。
func BenchmarkExpired(b *testing.B) {
	h := Hint{Key: "k", AtMs: 100}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if Expired(h, 200, 1000) {
			b.Fatal("不应过期")
		}
	}
}

// BenchmarkPending1200 量 1200 条提示的批量计数成本（事故规模）。
func BenchmarkPending1200(b *testing.B) {
	hs := make([]Hint, 1200)
	for i := range hs {
		hs[i] = Hint{Key: fmt.Sprintf("k-%04d", i), Target: 3, AtMs: 1000}
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if got := Pending(hs, 2000, 5000); got != 1200 {
			b.Fatalf("Pending=%d", got)
		}
	}
}

// BenchmarkQueueRecord 量单条入队成本（每次重置空队列，避免容量耗尽）。
func BenchmarkQueueRecord(b *testing.B) {
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		q, _ := NewQueue(5000, 1<<17)
		b.StartTimer()
		if err := q.Record(Hint{Key: "k", Target: 3, AtMs: 1000}); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkReplay1200 量 1200 条完整补送成本（无模拟延迟的真实投递）。
func BenchmarkReplay1200(b *testing.B) {
	deliver := func(ctx context.Context, target int, batch []Hint) error { return nil }
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		q, _ := NewQueue(5000, 4096)
		for j := 0; j < 1200; j++ {
			_ = q.RecordWrite(fmt.Sprintf("k-%04d", j), 3, 1000)
		}
		r, _ := NewReplay(q, deliver, ReplayConfig{Clock: fixedClock(2000)})
		if d, _ := r.ReplayAll(context.Background(), 3); d != 1200 {
			b.Fatalf("delivered=%d", d)
		}
	}
}

// TestJudgmentZeroAlloc 验收：时限判定与 Pending 计数零分配。
func TestJudgmentZeroAlloc(t *testing.T) {
	allocs := testing.AllocsPerRun(1000, func() {
		Expired(Hint{AtMs: 100}, 200, 1000)
		Pending([]Hint{{AtMs: 100}, {AtMs: 200}}, 200, 1000)
	})
	if allocs > 0 {
		t.Fatalf("判定路径分配 %v 次，want 0", allocs)
	}
}
