package hint

import (
	"context"
	"testing"
	"time"
)

// TestAcceptanceReplay1200Within10Seconds 验收：1200 条提示的补送耗时 10 秒以内。
// 用真实时钟与真实（无模拟延迟的）投递，测量记录 + 补送全流程墙钟时间。
func TestAcceptanceReplay1200Within10Seconds(t *testing.T) {
	const n = 1200
	q, err := NewQueue(5000, 1<<17)
	if err != nil {
		t.Fatal(err)
	}
	replay, err := NewReplay(q, func(ctx context.Context, target int, batch []Hint) error {
		return nil
	}, ReplayConfig{})
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	// 以真实当前毫秒作为写入时刻（TTL 从此刻起算）。
	at := int(time.Now().UnixMilli())
	for i := 0; i < n; i++ {
		if err := q.RecordWrite(hKey(i), 3, at); err != nil {
			t.Fatal(err)
		}
	}
	// 真实时钟：记录后立即补送，此时 now 远小于 ttl，不该发生过期。
	d, f := replay.ReplayAll(context.Background(), 3)
	elapsed := time.Since(start)
	if d != n || f != 0 {
		t.Fatalf("补送 delivered=%d failed=%d，want %d/0", d, f, n)
	}
	if elapsed > 10*time.Second {
		t.Fatalf("补送耗时 %v 超过 10 秒", elapsed)
	}
	t.Logf("1200 条记录+补送耗时 %v", elapsed)
}

// TestAcceptanceJudgmentFast 验收：单次时限判定与 Pending 计数足够快，
// 1200 条规模下不是瓶颈（批量均值硬门禁 1000ns/op 量级以下）。
func TestAcceptanceJudgmentFast(t *testing.T) {
	const n = 1200
	hs := make([]Hint, n)
	for i := range hs {
		hs[i] = Hint{Key: hKey(i), AtMs: 1000}
	}
	const nowMs = 1500
	const ttl = 5000
	const rounds = 200
	start := time.Now()
	sink := 0
	for r := 0; r < rounds; r++ {
		for i := range hs {
			if !Expired(hs[i], nowMs, ttl) {
				sink++
			}
		}
	}
	elapsed := time.Since(start)
	perCall := float64(elapsed.Nanoseconds()) / float64(rounds*n)
	if perCall > 1000 {
		t.Fatalf("单次判定 %.1fns 超过 1000ns 门禁", perCall)
	}
	t.Logf("单次判定 %.2fns（%d 次）", perCall, rounds*n)
}

// TestAcceptanceReplayLatencyUnderLoad 验收：补送路径在 1200 条规模下仍远快于
// 10 秒；并发多目标补送时也不退化。
func TestAcceptanceReplayLatencyUnderLoad(t *testing.T) {
	const perTarget = 300
	const targets = 4
	q, err := NewQueue(5000, 4096)
	if err != nil {
		t.Fatal(err)
	}
	at := int(time.Now().UnixMilli())
	for tgt := 0; tgt < targets; tgt++ {
		for i := 0; i < perTarget; i++ {
			if err := q.RecordWrite(hKey(tgt*perTarget+i), tgt, at); err != nil {
				t.Fatal(err)
			}
		}
	}
	replay, err := NewReplay(q, func(ctx context.Context, target int, batch []Hint) error {
		return nil
	}, ReplayConfig{BatchSize: 64, Workers: 4})
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	d, f := replay.ReplayTargets(context.Background(), []int{0, 1, 2, 3})
	elapsed := time.Since(start)
	if d != perTarget*targets || f != 0 {
		t.Fatalf("并发补送 delivered=%d failed=%d", d, f)
	}
	if elapsed > 10*time.Second {
		t.Fatalf("并发补送耗时 %v 超过 10 秒", elapsed)
	}
	t.Logf("并发 %d 目标 %d 条耗时 %v", targets, perTarget*targets, elapsed)
}
