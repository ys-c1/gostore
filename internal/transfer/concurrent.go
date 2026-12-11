package transfer

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// ConcurrentResult 是“并发转移观测到的任期一致”演练的证据。
type ConcurrentResult struct {
	TransferGoroutines int   `json:"transferGoroutines"`
	Observers          int   `json:"observers"`
	WriterWorkers      int   `json:"writerWorkers"`
	WritesPerWorker    int   `json:"writesPerWorker"`
	TotalWrites        int64 `json:"totalWrites"`

	TransferCalls     int64 `json:"transferCalls"`
	CompletedHandoffs int64 `json:"completedHandoffs"`
	SelfRejected      int64 `json:"selfRejected"`
	UnknownNodeCalls  int64 `json:"unknownNodeCalls"`
	UnexpectedErrors  int64 `json:"unexpectedErrors"`
	ReturnedTermBad   int64 `json:"returnedTermBad"`

	ClientFailures  int64 `json:"clientFailures"`
	AbsorbedRejects int64 `json:"absorbedRejects"`
	TotalServed     int64 `json:"totalServed"`

	ObserverSamples    int64             `json:"observerSamples"`
	ObserverMismatches int64             `json:"observerMismatches"`
	ObservedPairs      []string          `json:"observedPairs"`
	PairNotInChain     int64             `json:"pairNotInChain"`
	ObserverFinalMatch bool              `json:"observerFinalMatch"`
	FinalSnaps         []ClusterSnapshot `json:"finalSnaps,omitempty"`

	Chain           []Epoch           `json:"chain"`
	ChainConsistent bool              `json:"chainConsistent"`
	NodeStates      map[int]NodeState `json:"nodeStates"`
	NodesConverged  bool              `json:"nodesConverged"`
	Dual            DualReport        `json:"dual"`

	MaxTransferElapsedNs int64 `json:"maxTransferElapsedNs"`
	TransferDeadlineOK   bool  `json:"transferDeadlineOk"`
	WithinDeadlineCount  int64 `json:"withinDeadlineCount"`
}

// RunConcurrentTransfers 以真实 goroutine 跑高密度并发转移：
//
//   - 32 个转移协程并发发起 1/2 号节点之间的转移（含少量非法目标
//     与大量“目标即当前领导”的自身边界调用），所有 Transfer 在
//     transferMu 上全序化；
//   - 8 个观测协程持续轮询权威任期链，检查任期单调不减、观测到的
//     (term,leader) 对都在最终链上，并在收尾时给出最终快照；
//   - 12 个写协程各发 100 条当前领导写，转移风暴期间要求零客户端失败。
//
// 结束后校验：任期号严格连续、每任期唯一领导、两节点最终收敛到
// 链头任期与领导、所有观测者终态一致、每次成功转移返回的任期与
// 链上纪元一致、单次转移实测不超过 2000ms。
func RunConcurrentTransfers() ConcurrentResult {
	const (
		transferGoroutines = 32
		observerCount      = 8
		writerWorkers      = 12
		writesPerWorker    = 100
		deadlineNs         = AcceptDeadlineMs * int64(time.Millisecond)
	)

	c := NewCluster(StormPolicy(), RealClock{})
	ctx := context.Background()

	var (
		calls            atomic.Int64
		completed        atomic.Int64
		selfRej          atomic.Int64
		unknownCalls     atomic.Int64
		unexpected       atomic.Int64
		returnedBad      atomic.Int64
		clientFailures   atomic.Int64
		observerSamples  atomic.Int64
		observerMismatch atomic.Int64
		pairNotInChain   atomic.Int64
		maxElapsed       atomic.Int64
		withinDeadline   atomic.Int64
	)

	// 观测者：轮询链快照。
	stopObservers := make(chan struct{})
	var obsWG sync.WaitGroup
	var obsMu sync.Mutex
	observedPairSet := make(map[string]bool)
	finalSnaps := make([]ClusterSnapshot, 0, observerCount)

	for o := 0; o < observerCount; o++ {
		obsWG.Add(1)
		go func() {
			defer obsWG.Done()
			lastTerm := 0
			for {
				select {
				case <-stopObservers:
					snap := c.Snapshot()
					obsMu.Lock()
					finalSnaps = append(finalSnaps, snap)
					obsMu.Unlock()
					return
				default:
				}
				snap := c.Snapshot()
				head := snap.Chain[len(snap.Chain)-1]
				observerSamples.Add(1)
				if head.Term < lastTerm {
					observerMismatch.Add(1) // 任期倒退
				}
				lastTerm = head.Term
				obsMu.Lock()
				observedPairSet[fmt.Sprintf("%d:%d", head.Term, head.Leader)] = true
				obsMu.Unlock()
				runtime.Gosched()
			}
		}()
	}

	// 写风暴：全部走当前权威领导 + 透明重试。每条写之间留 100µs
	// 发压间隔，让 1200 条负载横跨约 70ms 的串行转移序列，从而真实
	// 经过多个 fence/promote 窗口（而非在转移开始前就跑完）。
	const writerPace = 100 * time.Microsecond
	var writerWG sync.WaitGroup
	for w := 0; w < writerWorkers; w++ {
		writerWG.Add(1)
		go func(w int) {
			defer writerWG.Done()
			cl := NewClient(c)
			for i := 0; i < writesPerWorker; i++ {
				req := WriteRequest{RequestID: int64(w*writesPerWorker + i + 100000), Key: "storm"}
				if _, err := cl.Write(ctx, req); err != nil {
					clientFailures.Add(1)
				}
				time.Sleep(writerPace)
			}
		}(w)
	}

	// 并发转移。目标序列在启动协程前用固定种子一次性生成：
	// math/rand.Rand 不是并发安全的，不能在多个转移协程里共享。
	rng := rand.New(rand.NewSource(20261212))
	targets := make([]int, transferGoroutines)
	for g := 0; g < transferGoroutines; g++ {
		targets[g] = 1 + rng.Intn(2) // 1 或 2
		if g%13 == 0 {
			targets[g] = 99 // 少量非法目标，验证错误分支
		}
	}
	var transferWG sync.WaitGroup
	for g := 0; g < transferGoroutines; g++ {
		transferWG.Add(1)
		go func(g, target int) {
			defer transferWG.Done()

			start := time.Now()
			tr, err := c.Transfer(ctx, target)
			elapsed := time.Since(start).Nanoseconds()
			for {
				old := maxElapsed.Load()
				if elapsed <= old || maxElapsed.CompareAndSwap(old, elapsed) {
					break
				}
			}
			if elapsed <= deadlineNs {
				withinDeadline.Add(1)
			}
			calls.Add(1)

			if err != nil {
				switch {
				case errors.Is(err, ErrTargetIsSelf):
					selfRej.Add(1)
				case errors.Is(err, ErrUnknownNode):
					unknownCalls.Add(1)
				default:
					unexpected.Add(1)
				}
				return
			}

			completed.Add(1)
			snap := c.Snapshot()
			// 任期从 InitialTerm=1 起严格连续，故 NewTerm 即链下标+1。
			idx := tr.NewTerm - 1
			if idx < 0 || idx >= len(snap.Chain) {
				returnedBad.Add(1)
				return
			}
			ep := snap.Chain[idx]
			if ep.Term != tr.NewTerm || ep.Leader != tr.To {
				returnedBad.Add(1)
			}
		}(g, targets[g])
	}

	transferWG.Wait()
	writerWG.Wait()

	close(stopObservers)
	obsWG.Wait()

	final := c.Snapshot()
	states := c.NodeStates()
	dual := c.Ledger().Snapshot()

	chainOK := ValidateTermChain(final.Chain)

	obsMu.Lock()
	pairs := make([]string, 0, len(observedPairSet))
	for p := range observedPairSet {
		pairs = append(pairs, p)
	}
	obsMu.Unlock()
	// 排序让报告稳定。
	sort.Strings(pairs)

	pairBad := int64(0)
	for _, p := range pairs {
		var term, leader int
		if _, err := fmt.Sscanf(p, "%d:%d", &term, &leader); err != nil {
			pairBad++
			continue
		}
		if !chainContainsPair(final.Chain, term, leader) {
			pairBad++
		}
	}
	pairNotInChain.Add(pairBad)

	finalMatch := len(finalSnaps) == observerCount
	for _, s := range finalSnaps {
		h := s.Chain[len(s.Chain)-1]
		fh := final.Chain[len(final.Chain)-1]
		if h.Term != fh.Term || h.Leader != fh.Leader || len(s.Chain) != len(final.Chain) {
			finalMatch = false
		}
	}

	converged := nodesConverged(final, states)

	var absorbed, served int64
	for _, st := range states {
		absorbed += st.Rejected
		served += st.ServedWrites
	}

	return ConcurrentResult{
		TransferGoroutines:   transferGoroutines,
		Observers:            observerCount,
		WriterWorkers:        writerWorkers,
		WritesPerWorker:      writesPerWorker,
		TotalWrites:          int64(writerWorkers * writesPerWorker),
		TransferCalls:        calls.Load(),
		CompletedHandoffs:    completed.Load(),
		SelfRejected:         selfRej.Load(),
		UnknownNodeCalls:     unknownCalls.Load(),
		UnexpectedErrors:     unexpected.Load(),
		ReturnedTermBad:      returnedBad.Load(),
		ClientFailures:       clientFailures.Load(),
		AbsorbedRejects:      absorbed,
		TotalServed:          served,
		ObserverSamples:      observerSamples.Load(),
		ObserverMismatches:   observerMismatch.Load(),
		ObservedPairs:        pairs,
		PairNotInChain:       pairNotInChain.Load(),
		ObserverFinalMatch:   finalMatch,
		FinalSnaps:           finalSnaps,
		Chain:                final.Chain,
		ChainConsistent:      chainOK,
		NodeStates:           states,
		NodesConverged:       converged,
		Dual:                 dual,
		MaxTransferElapsedNs: maxElapsed.Load(),
		TransferDeadlineOK:   maxElapsed.Load() <= deadlineNs,
		WithinDeadlineCount:  withinDeadline.Load(),
	}
}

// ValidateTermChain 校验权威任期链：从 term=1/leader=1 起，任期号
// 严格连续，每个任期一个领导，两节点拓扑下相邻纪元领导必须换人。
func ValidateTermChain(chain []Epoch) bool {
	if len(chain) == 0 {
		return false
	}
	if chain[0].Term != InitialTerm || chain[0].Leader != OldLeaderNode {
		return false
	}
	seenTerm := make(map[int]int, len(chain))
	for i, e := range chain {
		if e.Term != i+1 {
			return false
		}
		if e.Leader != OldLeaderNode && e.Leader != TargetNode {
			return false
		}
		if prev, ok := seenTerm[e.Term]; ok && prev != e.Leader {
			return false
		}
		seenTerm[e.Term] = e.Leader
		if i > 0 && e.Leader == chain[i-1].Leader {
			return false
		}
	}
	return true
}

func chainContainsPair(chain []Epoch, term, leader int) bool {
	for _, e := range chain {
		if e.Term == term && e.Leader == leader {
			return true
		}
	}
	return false
}

func nodesConverged(snap ClusterSnapshot, states map[int]NodeState) bool {
	fh := snap.Chain[len(snap.Chain)-1]
	for id, st := range states {
		if st.Term != fh.Term {
			return false
		}
		if id == fh.Leader {
			if st.Role != RoleLeader || st.Fenced {
				return false
			}
		} else {
			if st.Role != RoleFollower || st.Leader != fh.Leader {
				return false
			}
		}
	}
	return true
}

// BoundaryResult 是“目标即自身”边界演练的证据。
type BoundaryResult struct {
	DirectElapsedNs    int64  `json:"directElapsedNs"`
	DirectSentinel     bool   `json:"directSentinel"`
	DirectErr          string `json:"directError,omitempty"`
	StressCalls        int    `json:"stressCalls"`
	StressSentinel     int64  `json:"stressSentinel"`
	StressOtherErrors  int64  `json:"stressOtherErrors"`
	FastWithinDeadline bool   `json:"fastWithinDeadline"`
	ChainLen           int    `json:"chainLen"`
	Head               Epoch  `json:"head"`
	LeaderWriteOK      bool   `json:"leaderWriteOk"`
	LeaderWriteTerm    int    `json:"leaderWriteTerm"`
	PredicateSelfFalse bool   `json:"predicateSelfFalse"`
	ValidateSentinel   bool   `json:"validateSentinel"`
}

// RunSelfBoundary 覆盖题面点名的边界：转移目标就是当前领导自身。
// 要求：直接调用立即返回 ErrTargetIsSelf（绝不走 30s 超时等待）、
// 64 个并发自身调用全部命中同一哨兵、任期链与领导角色不变、
// 原领导数据面仍可正常写；同时锁定骨架 CanTransfer 口径与
// ValidateTransferRequest 的哨兵映射。
func RunSelfBoundary() BoundaryResult {
	c := NewCluster(DefaultPolicy(), RealClock{})
	ctx := context.Background()

	predicateSelfFalse := !CanTransfer(OldLeaderNode, OldLeaderNode)
	validateSentinel := errors.Is(ValidateTransferRequest(OldLeaderNode, OldLeaderNode), ErrTargetIsSelf)

	start := time.Now()
	_, err := c.Transfer(ctx, OldLeaderNode)
	directElapsed := time.Since(start).Nanoseconds()
	directSentinel := errors.Is(err, ErrTargetIsSelf)

	const stressN = 64
	var wg sync.WaitGroup
	var sentinel, other atomic.Int64
	for i := 0; i < stressN; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, e := c.Transfer(ctx, OldLeaderNode)
			if errors.Is(e, ErrTargetIsSelf) {
				sentinel.Add(1)
			} else if e != nil {
				other.Add(1)
			}
		}()
	}
	wg.Wait()

	snap := c.Snapshot()
	wr, werr := c.NodeWrite(OldLeaderNode, WriteRequest{RequestID: 1, Key: "self-boundary"}, c.Clock().NowMs())
	leaderWriteOK := werr == nil && wr.Node == OldLeaderNode && wr.Term == InitialTerm

	return BoundaryResult{
		DirectElapsedNs:    directElapsed,
		DirectSentinel:     directSentinel,
		DirectErr:          errErrorSafe(err),
		StressCalls:        stressN,
		StressSentinel:     sentinel.Load(),
		StressOtherErrors:  other.Load(),
		FastWithinDeadline: directElapsed <= AcceptDeadlineMs*int64(time.Millisecond),
		ChainLen:           len(snap.Chain),
		Head:               snap.Chain[len(snap.Chain)-1],
		LeaderWriteOK:      leaderWriteOK,
		LeaderWriteTerm:    wr.Term,
		PredicateSelfFalse: predicateSelfFalse,
		ValidateSentinel:   validateSentinel,
	}
}

// ValidateTransferRequest 在执行转移前校验 (leader,target)，
// 与骨架 CanTransfer 谓词同一口径：目标不存在由集群层校验，
// 这里只表达“不能转给自己”。
func ValidateTransferRequest(leader, target int) error {
	if !CanTransfer(leader, target) {
		return fmt.Errorf("%w: leader=%d target=%d", ErrTargetIsSelf, leader, target)
	}
	return nil
}

// errErrorSafe 把 error 转成字符串，nil 时返回空串（避免在结构体
// 字面量里直接调 err.Error() 造成 nil 解引用）。
func errErrorSafe(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}
