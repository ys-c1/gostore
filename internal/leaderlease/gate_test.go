package leaderlease

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

// 骨架 API 语义不被破坏：Lease.Valid / Renew / Fencing 仍由 leaderlease_test.go 覆盖。
// 这里覆盖新增的并发安全闸门。

func TestGateGrantAndStrictBoundary(t *testing.T) {
	clk := NewFakeClock(0)
	g := NewGate(1, clk)
	l := g.Grant(1, 0, 1000) // Until=1000
	if l.UntilMS != 1000 {
		t.Fatalf("Grant 到期点错误：%+v", l)
	}
	// 严格边界：now < Until 有效；now == Until 即过期（与骨架一致）。
	// 用同一个时钟推进时间，保证 Admit 判定与 Snapshot 视图一致。
	clk.Set(999)
	if err := g.Admit(clk.NowMS()); err != nil {
		t.Fatalf("到期前 1ms 应准入：%v", err)
	}
	clk.Set(1000)
	if err := g.Admit(clk.NowMS()); !errors.Is(err, ErrLeaseExpired) {
		t.Fatalf("恰好到期点必须拒绝且为 ErrLeaseExpired， got %v", err)
	}
	clk.Set(1001)
	if err := g.Admit(clk.NowMS()); !errors.Is(err, ErrLeaseExpired) {
		t.Fatalf("到期后应拒绝， got %v", err)
	}
	snap := g.Snapshot()
	if snap.Valid || !snap.Expired || snap.NowMS != 1001 ||
		snap.RejExpired != 2 || snap.Accepted != 1 {
		t.Fatalf("快照计数/状态不符：%+v", snap)
	}
}

func TestGateZeroTTLMeansNoLease(t *testing.T) {
	g := NewGate(1, NewFakeClock(0))
	if l := g.Grant(1, 0, 0); l.UntilMS != 0 {
		t.Fatalf("零 ttl 应返回空租约：%+v", l)
	}
	if err := g.Admit(0); !errors.Is(err, ErrNoLease) {
		t.Fatalf("无租约应 ErrNoLease， got %v", err)
	}
}

func TestGateRenewBeforeExpiryAndNotAfter(t *testing.T) {
	clk := NewFakeClock(0)
	g := NewGate(1, clk)
	g.Grant(1, 0, 1000)
	l, err := g.Renew(900, 200) // 新 Until=1100
	if err != nil {
		t.Fatalf("有效期内续约失败：%v", err)
	}
	if l.UntilMS != 1100 {
		t.Fatalf("续约到期点错误：%+v", l)
	}
	if err := g.Admit(1050); err != nil {
		t.Fatalf("续约窗口内应准入：%v", err)
	}
	// 越过新到期点后不可再续约。
	if _, err := g.Renew(1100, 200); !errors.Is(err, ErrRenewExpired) {
		t.Fatalf("过期续约必须 ErrRenewExpired， got %v", err)
	}
	if err := g.Admit(1100); !errors.Is(err, ErrLeaseExpired) {
		t.Fatalf("续约到期点应拒绝写入， got %v", err)
	}
}

func TestGateStepDownFencesEvenWhenLeaseValid(t *testing.T) {
	g := NewGate(1, NewFakeClock(0))
	g.Grant(1, 0, 60_000) // 租约还有 60s，模拟旧领导尚未察觉
	g.StepDown(2)
	if err := g.Admit(10); !errors.Is(err, ErrFenced) {
		t.Fatalf("更高任期栅栏后即使租约有效也必须 ErrFenced， got %v", err)
	}
	select {
	case <-g.Fenced():
	case <-time.After(time.Second):
		t.Fatal("Fenced 通道应关闭")
	}
	// 重复 StepDown 幂等，不 panic、不重复关闭通道。
	g.StepDown(2)
	g.StepDown(9)
	if g.Term() != 9 {
		t.Fatalf("任期应推进到 9， got %d", g.Term())
	}
}

func TestGateGrantResetsChannelsAndState(t *testing.T) {
	g := NewGate(1, NewFakeClock(0))
	g.Grant(1, 0, 100)
	g.Admit(100) // 锁存过期、关闭 Expired
	<-g.Expired()
	g.StepDown(2)
	<-g.Fenced()
	// 新任期周期重新 Grant：通道必须可再次关闭。
	g.Grant(2, 1000, 100)
	if err := g.Admit(1000); err != nil {
		t.Fatalf("新周期边界前不应受旧状态影响：%v", err)
	}
	if err := g.Admit(1100); !errors.Is(err, ErrLeaseExpired) {
		t.Fatalf("新周期应重新计过期：%v", err)
	}
	select {
	case <-g.Expired():
	default:
		t.Fatal("新周期 Expired 通道应再次关闭")
	}
}

func TestLogTermFenceAndSequence(t *testing.T) {
	l := NewLog()
	l.AdvanceTerm(2)
	if _, err := l.Append(Record{Term: 1, Leader: 1, Key: "a"}); !errors.Is(err, ErrStaleTerm) {
		t.Fatalf("低任期帧必须被日志栅栏拒绝， got %v", err)
	}
	seq, err := l.Append(Record{Term: 2, Leader: 2, Key: "a", Value: []byte("v")})
	if err != nil || seq != 1 {
		t.Fatalf("高任期帧应追加且 Seq=1：seq=%d err=%v", seq, err)
	}
	seq, err = l.Append(Record{Term: 3, Leader: 3, Key: "b"})
	if err != nil || seq != 2 || l.MaxTerm() != 3 {
		t.Fatalf("更高任期追加应推进 maxTerm：seq=%d err=%v max=%d", seq, err, l.MaxTerm())
	}
	// term=2 现在低于 maxTerm=3，也被拒。
	if _, err := l.Append(Record{Term: 2, Key: "c"}); !errors.Is(err, ErrStaleTerm) {
		t.Fatalf("任期倒退帧必须拒绝， got %v", err)
	}
	rec, ok := l.Get(1)
	if !ok || string(rec.Value) != "v" {
		t.Fatalf("Get 取回错误：%+v ok=%v", rec, ok)
	}
	if _, ok := l.Get(99); ok {
		t.Fatal("越界 Seq 应返回 false")
	}
}

func TestForkCountBaseline300(t *testing.T) {
	old := NewLegacyLeader(1, 1, IncidentNowMS)
	neu := NewLegacyLeader(2, 2, IncidentNowMS)
	for i := 1; i <= IncidentWritesPerLeader; i++ {
		old.Write(i)
		neu.Write(i)
	}
	if got := ForkCount(old.Records(), neu.Records()); got != IncidentWritesPerLeader {
		t.Fatalf("旧基线分叉数应为 %d， got %d", IncidentWritesPerLeader, got)
	}
	// 两个完全相同的分支不分叉。
	same := old.Records()
	if got := ForkCount(same, same); got != 0 {
		t.Fatalf("相同分支分叉应为 0， got %d", got)
	}
}

// TestConcurrentBoundaryAllReject 用屏障让 128 个 goroutine 在恰好到期点
// 并发判定，任何一个都必须得到 ErrLeaseExpired —— 边界上不允许竞态漏放。
func TestConcurrentBoundaryAllReject(t *testing.T) {
	const n = 128
	clk := NewFakeClock(500)
	g := NewGate(1, clk)
	g.Grant(1, 500, 500) // Until=1000
	const boundary = int64(1000)
	var wg sync.WaitGroup
	start := make(chan struct{})
	errs := make([]error, n)
	wg.Add(n)
	for i := 0; i < n; i++ {
		go func(i int) {
			defer wg.Done()
			<-start
			errs[i] = g.Admit(boundary)
		}(i)
	}
	close(start)
	wg.Wait()
	for i, err := range errs {
		if !errors.Is(err, ErrLeaseExpired) {
			t.Fatalf("goroutine %d 在到期点得到 %v，必须 ErrLeaseExpired", i, err)
		}
	}
}

// TestSnapshotConsistentUnderConcurrency 并发 Admit 与 Snapshot 时，
// 快照的计数之和必须自洽，且状态只可能从有效转向过期一次。
func TestSnapshotConsistentUnderConcurrency(t *testing.T) {
	clk := NewFakeClock(0)
	g := NewGate(7, clk)
	g.Grant(7, 0, 10_000)
	var wg sync.WaitGroup
	stop := make(chan struct{})
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				_ = g.Admit(clk.NowMS())
				if w%2 == 0 {
					_ = g.Snapshot()
				}
			}
		}(w)
	}
	time.Sleep(20 * time.Millisecond)
	clk.Set(10_000) // 恰好到期
	time.Sleep(20 * time.Millisecond)
	close(stop)
	wg.Wait()
	snap := g.Snapshot()
	if snap.Valid {
		t.Fatal("时钟越过到期点后快照不得仍为 Valid")
	}
	if snap.Accepted+snap.RejExpired+snap.RejFenced+snap.RejNoLease != snap.Checks {
		t.Fatalf("计数不自洽：%+v", snap)
	}
}

// TestExpiryWatcherDetectsWithin100ms 验证后台到期检测延迟远小于 100ms 门禁。
func TestExpiryWatcherDetectsWithin100ms(t *testing.T) {
	const samples = 20
	for i := 0; i < samples; i++ {
		ttl := 60 * time.Millisecond
		deadline := time.Now().Add(ttl)
		g := NewGate(1, SystemClock{})
		g.Grant(1, SystemClock{}.NowMS(), int64(ttl/time.Millisecond))
		ctx, cancel := context.WithCancel(context.Background())
		g.WatchExpiry(ctx, 2*time.Millisecond)
		select {
		case <-g.Expired():
			lat := time.Since(deadline)
			if lat > 100*time.Millisecond {
				cancel()
				t.Fatalf("第 %d 次检测延迟 %v 超过 100ms", i, lat)
			}
			if d := g.DetectionLatency(); d > 100*time.Millisecond {
				cancel()
				t.Fatalf("闸门记录检测延迟 %v 超过 100ms", d)
			}
		case <-time.After(100 * time.Millisecond):
			cancel()
			t.Fatalf("第 %d 次到期事件在 100ms 内未触发", i)
		}
		cancel()
	}
}
