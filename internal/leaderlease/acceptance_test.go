package leaderlease

import (
	"errors"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// 本文件把题面验收口径固化为包内测试，与 cmd/leasecheck 量化门禁共用
// scene.go 的同一份事故构造：
//
//	1. 租约过期即拒绝写；
//	2. 300+300 事故分叉为 0（旧基线复现 300 分叉）；
//	3. 检测延迟 <= 100ms；
//	4. 并发写观测到的租约状态一致（-race 下无数据竞争）；
//	5. 过期瞬间边界不退化（now==Until 全拒、判定不变慢）。
//
// 常驻内存 8MB 的量化口径由 cmd/leasecheck 对精简二进制测 VmHWM 给出。

func percentileDuration(d []time.Duration, p int) time.Duration {
	s := append([]time.Duration(nil), d...)
	sort.Slice(s, func(i, j int) bool { return s[i] < s[j] })
	if len(s) == 0 {
		return 0
	}
	idx := len(s) * p / 100
	if idx >= len(s) {
		idx = len(s) - 1
	}
	return s[idx]
}

func TestAcceptanceIncidentReplayForkZero(t *testing.T) {
	r := ReplayFixedIncident()

	// 验收对照：旧模型必须精确复现题面 300+300、分叉 300。
	if r.BaselineForks != IncidentWritesPerLeader {
		t.Fatalf("旧基线应复现分叉 %d，实际 %d", IncidentWritesPerLeader, r.BaselineForks)
	}
	if len(r.BaselineOld) != 300 || len(r.BaselineNew) != 300 {
		t.Fatalf("旧基线两分支应各 300 条：old=%d new=%d", len(r.BaselineOld), len(r.BaselineNew))
	}

	// 口径 1：旧领导 300 次写在逾期 8s 的时刻必须全部被过期拒绝。
	if r.OldOutcome.Attempts != 300 || r.OldOutcome.Accepted != 0 {
		t.Fatalf("旧领导尝试/接受数错误：%+v", r.OldOutcome)
	}
	if r.OldOutcome.Expired != 300 {
		t.Fatalf("旧领导应 300 次全部 ErrLeaseExpired，分类=%+v", r.OldOutcome)
	}
	if len(r.OldAccepted) != 0 {
		t.Fatalf("旧领导不得有任何记录进入共享日志，实际 %d", len(r.OldAccepted))
	}
	// 新领导 300 次全部接受。
	if r.NewOutcome.Attempts != 300 || r.NewOutcome.Accepted != 300 || r.NewOutcome.OtherError != 0 {
		t.Fatalf("新领导应 300/300 接受：%+v", r.NewOutcome)
	}

	// 口径 2：共享日志只有新领导 term=2 的单一连续链，分叉为 0。
	if r.Log.Len() != 300 || len(r.Shared) != 300 {
		t.Fatalf("共享日志应恰有 300 帧，log=%d shared=%d", r.Log.Len(), len(r.Shared))
	}
	if !r.Chain.SeqsContiguous || !r.Chain.UniqueKeys {
		t.Fatalf("链条 Seq 应连续且键唯一：%+v", r.Chain)
	}
	if r.Chain.StaleTermFrames != 0 {
		t.Fatalf("共享日志不得混入低于 term=%d 的帧：%+v", IncidentNewTerm, r.Chain)
	}
	if len(r.Chain.Leaders) != 1 || r.Chain.Leaders[IncidentNewLeaderID] != 300 {
		t.Fatalf("共享日志只能有新领导一个分支：%v", r.Chain.Leaders)
	}
	if !r.KeyValueOK || !r.ReturnSeqOK {
		t.Fatalf("键→载荷一致=%v 返回 Seq 1..300 各一次=%v", r.KeyValueOK, r.ReturnSeqOK)
	}
	// 修复后系统中旧领导已提交分支长度为 0：两个已提交分支的分叉位置数为 0。
	if forks := ForkCount(r.OldAccepted, r.Shared); forks != 0 {
		t.Fatalf("旧分支（空）与共享链比较不应产生分叉计数， got %d", forks)
	}
}

func TestAcceptanceExpiryRejectsEveryWriteAtEightSeconds(t *testing.T) {
	// 不依赖完整回放：单独构造“过期正好 8 秒”的闸门，连续 300 次写全拒。
	clk := NewFakeClock(IncidentNowMS) // 10000 = Until(2000)+8000
	g := NewGate(IncidentOldLeaderID, clk)
	g.Grant(IncidentOldTerm, IncidentOldGrantAtMS, IncidentOldTTLMS)
	log := NewLog()
	st := NewStore(g, log)
	for i := 0; i < IncidentWritesPerLeader; i++ {
		_, err := st.Write(fmt.Sprintf("k-%d", i), OldLeaderValue(i+1))
		if !errors.Is(err, ErrLeaseExpired) {
			t.Fatalf("第 %d 次写应被过期拒绝， got %v", i, err)
		}
	}
	if log.Len() != 0 {
		t.Fatalf("300 次拒绝后日志帧数应为 0， got %d", log.Len())
	}
	snap := g.Snapshot()
	if snap.RejExpired != 300 || snap.Accepted != 0 {
		t.Fatalf("闸门计数错误：%+v", snap)
	}
}

func TestAcceptanceConcurrentWritersObserveConsistentState(t *testing.T) {
	// 16 worker x 50 = 800 并发写，全部在同一有效租约区间，
	// 共享闸门+日志必须给出连续 Seq、唯一键、一致的任期/到期快照。
	const workers, per = 16, 50
	const total = workers * per
	clk := NewFakeClock(1000)
	g := NewGate(9, clk)
	g.Grant(3, 0, 10_000) // Until=10000，时钟钉在 1000
	log := NewLog()
	st := NewStore(g, log)

	var wg sync.WaitGroup
	var mu sync.Mutex
	seqs := make(map[int64]int, total)
	errCh := make(chan error, total)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for j := 0; j < per; j++ {
				key := fmt.Sprintf("w%02d-i%03d", w, j)
				rec, err := st.Write(key, []byte(key))
				if err != nil {
					errCh <- err
					return
				}
				mu.Lock()
				seqs[rec.Seq]++
				mu.Unlock()
			}
		}(w)
	}
	// 并发观察者：只允许读到同一个 (Term=3, Until=10000, Now=1000) 且 Valid=true。
	stop := make(chan struct{})
	var obsWg sync.WaitGroup
	var badObs atomic.Int64
	obsWg.Add(1)
	go func() {
		defer obsWg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			s := g.Snapshot()
			if s.Term != 3 || s.UntilMS != 10_000 || !s.Valid || s.NowMS != 1000 {
				badObs.Add(1)
			}
		}
	}()
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("并发写出现非预期错误：%v", err)
	}
	close(stop)
	obsWg.Wait()

	if len(seqs) != total {
		t.Fatalf("Seq 去重后应为 %d， got %d", total, len(seqs))
	}
	for s := int64(1); s <= total; s++ {
		if seqs[s] != 1 {
			t.Fatalf("Seq %d 出现次数=%d，必须恰好 1 次", s, seqs[s])
		}
	}
	if log.Len() != total {
		t.Fatalf("日志帧数应为 %d， got %d", total, log.Len())
	}
	if bad := badObs.Load(); bad != 0 {
		t.Fatalf("并发观察者读到不一致租约状态 %d 次", bad)
	}
}

func TestAcceptanceRealTimeBoundaryStorm(t *testing.T) {
	// 真实时钟下让写风暴跨越到期点：任何在到期点之后准入的写都不允许发生；
	// 所有被接受的写，其记录时刻必须严格小于 Until。
	ttl := 120 * time.Millisecond
	g := NewGate(1, SystemClock{})
	grantAt := g.NowMS()
	g.Grant(1, grantAt, int64(ttl/time.Millisecond))
	until := g.UntilMS()

	const writers = 16
	var wg sync.WaitGroup
	var acceptedMu sync.Mutex
	acceptedAt := make([]int64, 0, 4096)
	var rejectedExpired atomic.Int64
	var otherErr atomic.Int64
	stop := make(chan struct{})
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				now := g.NowMS()
				_, err := g.Commit(now, func() (int64, error) { return 1, nil })
				if err == nil {
					acceptedMu.Lock()
					acceptedAt = append(acceptedAt, now)
					acceptedMu.Unlock()
				} else if errors.Is(err, ErrLeaseExpired) {
					rejectedExpired.Add(1)
				} else {
					otherErr.Add(1)
				}
			}
		}()
	}
	time.Sleep(ttl + 80*time.Millisecond)
	close(stop)
	wg.Wait()

	if otherErr.Load() != 0 {
		t.Fatalf("出现过期之外的错误 %d 次", otherErr.Load())
	}
	acceptedMu.Lock()
	defer acceptedMu.Unlock()
	for _, at := range acceptedAt {
		if at >= until {
			t.Fatalf("存在到期点之后被接受的写：at=%d until=%d", at, until)
		}
	}
	if rejectedExpired.Load() == 0 {
		t.Fatal("跨越边界后应观察到大量过期拒绝")
	}
}

func TestAcceptanceBoundaryLatencyNoDegrade(t *testing.T) {
	// 边界判定热路径延迟门：30000 次 Admit（覆盖到期前/恰好/到期后）p99 远低于 100ms。
	g := NewGate(1, NewFakeClock(0))
	g.Grant(1, 0, 1000) // Until=1000
	samples := make([]time.Duration, 0, 30000)
	for i := 0; i < 30000; i++ {
		now := int64(999 + i%3) // 999 有效 / 1000、1001 过期
		start := time.Now()
		_ = g.Admit(now)
		samples = append(samples, time.Since(start))
	}
	if p99 := percentileDuration(samples, 99); p99 > 100*time.Millisecond {
		t.Fatalf("边界判定 p99=%v 超过 100ms", p99)
	}
}

func TestAcceptanceFenceAfterNewLeaderElected(t *testing.T) {
	// 新领导已选出（term=2），旧领导租约在时钟意义上仍有效，
	// 但任期栅栏 + 日志栅栏必须双重拒绝旧领导写入。
	clk := NewFakeClock(100)
	old := NewGate(1, clk)
	old.Grant(1, 0, 60_000)
	log := NewLog()
	log.AdvanceTerm(2)
	old.StepDown(2)
	st := NewStore(old, log)
	if _, err := st.Write("x", []byte("y")); !errors.Is(err, ErrFenced) {
		t.Fatalf("旧领导应被任期栅栏拒绝， got %v", err)
	}
	if log.Len() != 0 {
		t.Fatal("被栅栏的旧领导不得写入日志")
	}
	// 新领导正常写。
	neu := NewGate(2, clk)
	neu.Grant(2, 100, 60_000)
	ns := NewStore(neu, log)
	rec, err := ns.Write("ok", []byte("v"))
	if err != nil || rec.Term != 2 {
		t.Fatalf("新领导写入失败：rec=%+v err=%v", rec, err)
	}
}

func TestAcceptanceRepeatedIncidentDeterministic(t *testing.T) {
	// 多轮回放结果必须恒定：每轮基线分叉 300、修复后旧 0 接受、新 300、链条 300。
	for round := 0; round < 20; round++ {
		r := ReplayFixedIncident()
		if r.BaselineForks != 300 || r.OldOutcome.Accepted != 0 ||
			r.OldOutcome.Expired != 300 || r.NewOutcome.Accepted != 300 ||
			r.Log.Len() != 300 || !r.KeyValueOK || !r.ReturnSeqOK {
			t.Fatalf("第 %d 轮回放不稳定：%+v", round, r)
		}
	}
}
