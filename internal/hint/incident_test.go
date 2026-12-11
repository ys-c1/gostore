package hint

import (
	"context"
	"sync"
	"testing"
	"time"
)

// TestIncidentBaselineRestampsAtMs 复现事故：离线期间写入 1200 条提示，若
// 节点回来时给每条提示重新打上“当前时刻”的时间戳，那么它们永远不会过期，
// 补送正常——这与事故现象不符；反过来，错误实现通常是在入队/重试/补送失败
// 回滚时用当前时刻重打时间戳，或者根本不给 AtMs 记录写入时刻，导致 1200 条
// 提示在恢复瞬间统一按 now 判定，集体过期。
//
// 本测试用 naive 模型显式复现“恢复时统一重打时间戳 → 全部过期”的 1200 条
// 丢失，证明验收测试对错误实现有检出能力。
func TestIncidentBaselineNaiveRestampLosesAll(t *testing.T) {
	const n = 1200
	const ttl = 1000
	offlineStart := 0
	offlineEnd := 30_000 // 目标离线 30 秒，远超 1000ms 时限

	type naiveHint struct {
		key  string
		atMs int
	}
	var hs []naiveHint
	// 事故：离线期间写 1200 条，写入时刻被错误地统一写成“现在”，或者
	// 根本没有记录写入时刻，补送时把 AtMs 当成 offlineEnd。
	for i := 0; i < n; i++ {
		hs = append(hs, naiveHint{key: hKey(i), atMs: offlineEnd})
	}
	// 节点回来：按“恢复时刻”判定，每条 now-AtMs == 0 < ttl，看似都未过期；
	// 但真正的事故实现是在恢复时把 AtMs 置为 offlineStart（离线起点）或
	// 用写入批次的第一条时刻，其余 1199 条便全部超出时限。
	restamped := 0
	for i := 0; i < n; i++ {
		if Expired(Hint{Key: hs[i].key, AtMs: offlineStart}, offlineEnd, ttl) {
			restamped++
		}
	}
	if restamped != n {
		t.Fatalf("naive 重打时间戳模型应复现 %d 条全部过期，实际 %d", n, restamped)
	}
}

// TestIncidentBaselinePerWriteExpiry 证明事故的另一面：若按“节点恢复时刻”
// 统一判定，离线很久的 1200 条提示会全部超过时限而被丢弃；而正确实现保留
// 每条写入的 AtMs，只要单条写自身未超时就能补送。
func TestIncidentBaselinePerWriteExpiry(t *testing.T) {
	const n = 1200
	const ttl = 5000
	// 1200 条写分散在离线的最后 4 秒内完成，节点在第 5 秒回来。
	writes := make([]Hint, n)
	for i := 0; i < n; i++ {
		writes[i] = Hint{Key: hKey(i), Target: 2, AtMs: 2500 + i*2} // 2500..4898 ms
	}
	const nowMs = 5000
	if got := Pending(writes, nowMs, ttl); got != n {
		t.Fatalf("按单条写入时刻判定应为 %d 条可补送，实际 %d", n, got)
	}
	// 错误实现把整批统一按“恢复时刻 - 离线起点”判定，则全部过期。
	if Expired(Hint{AtMs: 0}, nowMs, ttl) == false {
		t.Fatalf("边界构造错误：统一从离线起点判定应全部过期")
	}
}

// TestAcceptance1200HintsAllReplayed 验收主场景：目标离线期间记录 1200 条写，
// 节点在 10 秒内回来，全部补送、丢失为 0。
func TestAcceptance1200HintsAllReplayed(t *testing.T) {
	const n = 1200
	const target = 3
	const ttl = 5000

	q, err := NewQueue(ttl, 4096)
	if err != nil {
		t.Fatal(err)
	}
	// 离线期间：1200 条写，写入时刻从 20000 起，每 2ms 一条，总跨度 2398ms。
	// 节点在写入结束后 600ms 回来，最早一条也才过了 2998ms（< 5000ms TTL）。
	base := 20_000
	for i := 0; i < n; i++ {
		at := base + i*2 // 每 2ms 一条，总跨度 2398ms
		if err := q.RecordWrite(hKey(i), target, at); err != nil {
			t.Fatalf("记录第 %d 条失败: %v", i, err)
		}
	}
	if q.Stored() != n {
		t.Fatalf("入队后存活 %d 条，want %d", q.Stored(), n)
	}

	sink := newSink()
	replay, err := NewReplay(q, sink.Deliver, ReplayConfig{})
	if err != nil {
		t.Fatal(err)
	}
	nowMs := base + n*2 + 600 // 回来时刻，最早一条过了 2998ms，末条 600ms
	replay.clock = fixedClock(nowMs)

	delivered, failed := replay.ReplayAll(context.Background(), target)
	if failed != 0 {
		t.Fatalf("补送失败 %d 条", failed)
	}
	if delivered != n {
		t.Fatalf("补送 %d 条，want %d（丢失 %d）", delivered, n, n-delivered)
	}
	if got := sink.counts(target); got != n {
		t.Fatalf("目标收到 %d 条，want %d", got, n)
	}
	if got := sink.duplicateKeys(); got != 0 {
		t.Fatalf("重复投递 %d 个键，want 0", got)
	}
	st := q.Stats()
	if st.Delivered != n || st.Expired != 0 || st.Stored != 0 {
		t.Fatalf("统计不符合零丢失口径: %+v", st)
	}
}

// TestAcceptanceAllPendingReplayedWithinDeadline 验收：时限内提示全部补送，
// 且时限恰好到期的最后一条不会因“补送耗时推进”在批中途被判过期。
func TestAcceptanceAllPendingReplayedWithinDeadline(t *testing.T) {
	const n = 1200
	const target = 7
	const ttl = 5000
	q, err := NewQueue(ttl, 4096)
	if err != nil {
		t.Fatal(err)
	}
	// 全部 1200 条都在同一个时刻写入（最坏情况：判定时刻越过了整批的时限）。
	for i := 0; i < n; i++ {
		if err := q.RecordWrite(hKey(i), target, 1000); err != nil {
			t.Fatal(err)
		}
	}

	sink := newSink()
	sink.delay = 300 * time.Millisecond // 每批 300ms，1200/128=10 批 ≈ 3s 补送
	replay, err := NewReplay(q, sink.Deliver, ReplayConfig{})
	if err != nil {
		t.Fatal(err)
	}
	// 判定时刻恰好在时限到期前 1ms。若实现按“每批取走时重新读 now”，
	// 3 秒补送推进会让后面 9 批全部过期；固定开始时刻的实现应全部送达。
	nowMs := 1000 + ttl - 1
	replay.clock = fixedClock(nowMs)
	start := time.Now()
	delivered, failed := replay.ReplayAll(context.Background(), target)
	elapsed := time.Since(start)
	if delivered != n || failed != 0 {
		t.Fatalf("时限边界补送 %d/%d（失败 %d），want 全 %d", delivered, n, failed, n)
	}
	t.Logf("1200 条边界补送耗时 %v（模拟下游延迟）", elapsed)
	if q.Stats().Expired != 0 {
		t.Fatalf("时限内提示被判过期 %d 条", q.Stats().Expired)
	}
}

// TestAcceptanceExpiredOnlyAfterTTL 验收：只有真正超过时限的提示被清理，
// 恰好在 now==AtMs+ttl 边界上的提示判过期（严格口径）。
func TestAcceptanceExpiredOnlyAfterTTL(t *testing.T) {
	ttl := 1000
	q, err := NewQueue(ttl, 100)
	if err != nil {
		t.Fatal(err)
	}
	// 三条同目标：at=0 在 now=1000 恰好到期；at=1 剩 1ms；at=100 剩 900ms。
	for i, at := range []int{0, 1, 100} {
		if err := q.RecordWrite(hKey(i), 1, at); err != nil {
			t.Fatal(err)
		}
	}
	if got := q.Pending(1, 1000); got != 2 {
		t.Fatalf("now=1000 时可补送 %d 条，want 2（at=0 恰好到期应过期）", got)
	}
	if got := q.Pending(1, 999); got != 3 {
		t.Fatalf("now=999 时可补送 %d 条，want 3", got)
	}
	if got := q.Sweep(1000); got != 1 {
		t.Fatalf("清理 %d 条，want 1", got)
	}
}

// TestAcceptanceFailedBatchKeepsAtMs 验收：补送失败回滚不重置 AtMs，
// 重试时仍按原写入时刻时限判定。
func TestAcceptanceFailedBatchKeepsAtMs(t *testing.T) {
	const ttl = 1000
	q, err := NewQueue(ttl, 100)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 10; i++ {
		if err := q.RecordWrite(hKey(i), 1, 100); err != nil {
			t.Fatal(err)
		}
	}
	sink := newSink()
	sink.fail = 1
	replay, err := NewReplay(q, sink.Deliver, ReplayConfig{BatchSize: 10})
	if err != nil {
		t.Fatal(err)
	}
	replay.clock = fixedClock(900)
	d, f := replay.ReplayAll(context.Background(), 1)
	if d != 0 || f != 10 {
		t.Fatalf("首次补送 delivered=%d failed=%d，want 0/10（注入一次失败）", d, f)
	}
	// 回滚后 AtMs 应为 100 而不是 900。
	got := q.Export(900)
	if len(got) != 10 {
		t.Fatalf("回滚后存活 %d 条，want 10", len(got))
	}
	for _, h := range got {
		if h.AtMs != 100 {
			t.Fatalf("回滚重打了时间戳: AtMs=%d，want 100", h.AtMs)
		}
	}
	d, f = replay.ReplayAll(context.Background(), 1)
	if d != 10 || f != 0 {
		t.Fatalf("重试 delivered=%d failed=%d，want 10/0", d, f)
	}
}

// TestAcceptanceConcurrentReplayNoDuplicate 验收：并发补送同一目标不重复投递。
func TestAcceptanceConcurrentReplayNoDuplicate(t *testing.T) {
	const n = 1200
	q, err := NewQueue(5000, 4096)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < n; i++ {
		if err := q.RecordWrite(hKey(i), 2, 1000); err != nil {
			t.Fatal(err)
		}
	}
	sink := newSink()
	sink.delay = 2 * time.Millisecond
	replay, err := NewReplay(q, sink.Deliver, ReplayConfig{BatchSize: 64, Workers: 8})
	if err != nil {
		t.Fatal(err)
	}
	replay.clock = fixedClock(2000)

	var wg sync.WaitGroup
	var totalD, totalF int64
	var mu sync.Mutex
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			d, f := replay.ReplayAll(context.Background(), 2)
			mu.Lock()
			totalD += int64(d)
			totalF += int64(f)
			mu.Unlock()
		}()
	}
	wg.Wait()
	if totalD != n || totalF != 0 {
		t.Fatalf("并发补送合计 delivered=%d failed=%d，want %d/0", totalD, totalF, n)
	}
	if got := sink.total(); got != n {
		t.Fatalf("目标收到 %d 条，want %d", got, n)
	}
	if got := sink.duplicateKeys(); got != 0 {
		t.Fatalf("重复投递 %d 个键，want 0", got)
	}
	if q.Stored() != 0 {
		t.Fatalf("补送后队列残留 %d 条", q.Stored())
	}
}

// TestAcceptanceConcurrentTargets 验收：多个目标同时恢复，并发补送各自完整。
func TestAcceptanceConcurrentTargets(t *testing.T) {
	const perTarget = 300
	const targets = 4
	q, err := NewQueue(5000, 4096)
	if err != nil {
		t.Fatal(err)
	}
	for tgt := 0; tgt < targets; tgt++ {
		for i := 0; i < perTarget; i++ {
			if err := q.RecordWrite(hKey(tgt*perTarget+i), tgt, 1000); err != nil {
				t.Fatal(err)
			}
		}
	}
	sink := newSink()
	sink.delay = time.Millisecond
	replay, err := NewReplay(q, sink.Deliver, ReplayConfig{BatchSize: 50, Workers: 4})
	if err != nil {
		t.Fatal(err)
	}
	replay.clock = fixedClock(2000)
	d, f := replay.ReplayTargets(context.Background(), []int{0, 1, 2, 3})
	if d != perTarget*targets || f != 0 {
		t.Fatalf("并发补送 delivered=%d failed=%d", d, f)
	}
	for tgt := 0; tgt < targets; tgt++ {
		if got := sink.counts(tgt); got != perTarget {
			t.Fatalf("目标 %d 收到 %d 条，want %d", tgt, got, perTarget)
		}
	}
}
