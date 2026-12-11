package lagmon

import (
	"sync"
	"testing"
)

func TestGaugePublishSnapshotCoherent(t *testing.T) {
	g := NewGauge()
	if _, ok := g.Snapshot(); ok {
		t.Fatal("空仪表不应有读数")
	}
	r := g.Publish(Reading{AtMs: 1, CommitSeq: 10, AppliedSeq: 8, Pending: 2, LagMs: 12})
	if !r.Coherent() || r.Version != 1 {
		t.Fatalf("首份读数应自洽且版本为 1：%+v", r)
	}
	got, ok := g.Snapshot()
	if !ok || got != r {
		t.Fatalf("Snapshot 应返回刚发布的读数：%+v ok=%v", got, ok)
	}
	r2 := g.Publish(Reading{AtMs: 2, CommitSeq: 11, AppliedSeq: 11, Pending: 0, LagMs: 3})
	if r2.Version != 2 {
		t.Fatalf("版本应单调递增到 2：%d", r2.Version)
	}
}

func TestReadingCoherentRejectsTornPair(t *testing.T) {
	// 这正是旧实现两个裸计数器可能拼出的撕裂快照：Pending 与序号差不符。
	torn := Reading{CommitSeq: 100, AppliedSeq: 90, Pending: 5, LagMs: 10}
	if torn.Coherent() {
		t.Fatal("撕裂快照必须被判为不自洽")
	}
	badOrder := Reading{CommitSeq: 10, AppliedSeq: 12, Pending: 0}
	if badOrder.Coherent() {
		t.Fatal("Applied>Commit 必须不自洽")
	}
}

// TestGaugeConcurrentPublishRead 用真实 goroutine 压仪表，配合
// `go test -race` 验证并发观测读到的永远是完整快照。
func TestGaugeConcurrentPublishRead(t *testing.T) {
	g := NewGauge()
	const writers = 4
	const readers = 16
	const rounds = 2000

	var wg sync.WaitGroup
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < rounds; i++ {
				commit := uint64(w*rounds + i + 1)
				applied := commit
				g.Publish(Reading{AtMs: int64(i), CommitSeq: commit, AppliedSeq: applied,
					SentSeq: commit, Pending: 0, LagMs: 1, LinkUp: true})
			}
		}(w)
	}
	var violations int64
	var vmu sync.Mutex
	for r := 0; r < readers; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < rounds; i++ {
				rd, ok := g.Snapshot()
				if !ok {
					continue
				}
				if !rd.Coherent() {
					vmu.Lock()
					violations++
					vmu.Unlock()
				}
			}
		}()
	}
	wg.Wait()
	if violations != 0 {
		t.Fatalf("并发读到不自洽快照 %d 次", violations)
	}
}

func TestAlertTrackerConsecutive(t *testing.T) {
	a := NewAlertTracker(1000, 2)
	if a.Observe(500) {
		t.Fatal("首次未越限不应告警")
	}
	if a.Observe(1200) {
		t.Fatal("连续 1 次越限不应告警")
	}
	if !a.Observe(1300) {
		t.Fatal("连续 2 次越限应告警")
	}
	if a.Streak() != 2 || !a.Alerting {
		t.Fatalf("应保持告警态 streak=%d alerting=%v", a.Streak(), a.Alerting)
	}
	if a.Observe(10) {
		t.Fatal("回落应清除告警")
	}
	if a.Alerting || a.Streak() != 0 {
		t.Fatal("回落后状态应清零")
	}
	// 抖动：越限-正常-越限不应累计。
	if a.Observe(1500) || a.Observe(10) || a.Observe(1500) {
		t.Fatal("中间恢复后连续计数应重置，仍需再连续 2 次")
	}
	if !a.Observe(1500) {
		t.Fatal("再次连续 2 次越限应告警")
	}
}
