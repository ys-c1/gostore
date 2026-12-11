package hint

import (
	"context"
	"errors"
	"testing"
)

// TestQueueCapacityRejectsExplicitly 验收：容量满时显式拒绝（ErrFull），
// 不静默丢弃；被拒的写由调用方可见。
func TestQueueCapacityRejectsExplicitly(t *testing.T) {
	q, err := NewQueue(1000, 4)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 4; i++ {
		if err := q.RecordWrite(hKey(i), 1, 100); err != nil {
			t.Fatalf("第 %d 条应入队: %v", i, err)
		}
	}
	if err := q.RecordWrite("overflow", 1, 100); !errors.Is(err, ErrFull) {
		t.Fatalf("容量满应返回 ErrFull，实际 %v", err)
	}
	if st := q.Stats(); st.Rejected != 1 || st.Stored != 4 {
		t.Fatalf("拒绝计数/存活不符: %+v", st)
	}
	// 补送后可再入队。
	sink := newSink()
	replay, _ := NewReplay(q, sink.Deliver, ReplayConfig{BatchSize: 4})
	replay.clock = fixedClock(200)
	replay.ReplayAll(context.Background(), 1)
	if err := q.RecordWrite("after", 1, 150); err != nil {
		t.Fatalf("腾空后应可入队: %v", err)
	}
}

// TestQueueRejectsInvalid 验收：非法配置与非法提示返回明确错误。
func TestQueueRejectsInvalid(t *testing.T) {
	if _, err := NewQueue(0, 4); !errors.Is(err, ErrInvalidTTL) {
		t.Fatalf("ttl=0 应报 ErrInvalidTTL，实际 %v", err)
	}
	if _, err := NewQueue(1000, 0); !errors.Is(err, ErrInvalidCapacity) {
		t.Fatalf("capacity=0 应报 ErrInvalidCapacity，实际 %v", err)
	}
	q, _ := NewQueue(1000, 4)
	if err := q.Record(Hint{Key: "", AtMs: 1}); !errors.Is(err, ErrInvalidHint) {
		t.Fatalf("空键应报 ErrInvalidHint，实际 %v", err)
	}
	if err := q.Record(Hint{Key: "k", AtMs: -1}); !errors.Is(err, ErrInvalidHint) {
		t.Fatalf("负 AtMs 应报 ErrInvalidHint，实际 %v", err)
	}
	if _, err := NewReplay(nil, nil, ReplayConfig{}); !errors.Is(err, ErrNilQueue) {
		t.Fatalf("nil queue 应报 ErrNilQueue，实际 %v", err)
	}
	if _, err := NewReplay(q, nil, ReplayConfig{}); !errors.Is(err, ErrNilDeliver) {
		t.Fatalf("nil deliver 应报 ErrNilDeliver，实际 %v", err)
	}
}

// TestQueueImportKeepsAtMs 验收：导入保留原 AtMs，恢复不会误判过期。
func TestQueueImportKeepsAtMs(t *testing.T) {
	q, _ := NewQueue(5000, 4096)
	hs := make([]Hint, 1200)
	for i := range hs {
		hs[i] = Hint{Key: hKey(i), Target: 2, AtMs: 30_000 + i}
	}
	added, rejected := q.Import(hs)
	if added != 1200 || rejected != 0 {
		t.Fatalf("Import added=%d rejected=%d", added, rejected)
	}
	now := 30_000 + 1200 + 1000 // 恢复时刻，最早一条过了 2200ms < 5000ms
	if got := q.Pending(2, now); got != 1200 {
		t.Fatalf("Import 后待补送 %d 条，want 1200（不得重打时间戳）", got)
	}
}

// TestRemainingAndExpiresAt 验收：剩余时限与过期时刻辅助函数口径一致。
func TestRemainingAndExpiresAt(t *testing.T) {
	h := Hint{Key: "k", AtMs: 100}
	if got := ExpiresAt(h, 1000); got != 1100 {
		t.Fatalf("ExpiresAt=%d，want 1100", got)
	}
	if got := Remaining(h, 1099, 1000); got != 1 {
		t.Fatalf("Remaining=%d，want 1", got)
	}
	if got := Remaining(h, 1100, 1000); got != 0 {
		t.Fatalf("恰好到期 Remaining=%d，want 0", got)
	}
	if !Live(h, 1099, 1000) || Live(h, 1100, 1000) {
		t.Fatalf("Live 边界错误")
	}
}
