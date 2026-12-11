package transfer

import (
	"context"
	"fmt"
	"sync"
	"time"
)

// WaveStats 是一条 300 条写负载波的本地聚合（每个波只有一个
// 发压协程，计数无需原子操作）。
type WaveStats struct {
	Name               string        `json:"name"`
	PinnedNode         int           `json:"pinnedNode"`
	Requests           int           `json:"requests"`
	Succeeded          int           `json:"succeeded"`
	ClientFailures     int64         `json:"clientFailures"`
	Attempts           int64         `json:"attempts"`
	RejectionsAbsorbed int64         `json:"rejectionsAbsorbed"`
	ServedOnPinned     int64         `json:"servedOnPinned"`
	ServedOnOldAtTerm1 int64         `json:"servedOnOldAtTerm1"`
	FinalNodeCounts    map[int]int64 `json:"finalNodeCounts"`
	ElapsedNs          int64         `json:"elapsedNs"`
	PacingMs           int64         `json:"pacingMs"`
}

// IncidentResult 是题面事故在修复后实现上的完整实测证据。
type IncidentResult struct {
	Transfer          *TransferResult `json:"transfer"`
	TransferErr       string          `json:"transferError,omitempty"`
	TransferElapsedNs int64           `json:"transferElapsedNs"`
	TransferElapsedMs float64         `json:"transferElapsedMs"`
	WithinDeadline    bool            `json:"withinDeadline"`
	DeadlineMs        int64           `json:"deadlineMs"`

	OldWave          WaveStats `json:"oldWave"`
	NewWave          WaveStats `json:"newWave"`
	TotalRequests    int       `json:"totalRequests"`
	TotalSucceeded   int64     `json:"totalSucceeded"`
	ClientFailures   int64     `json:"clientFailures"`
	AbsorbedAttempts int64     `json:"absorbedAttempts"`

	Dual       DualReport        `json:"dual"`
	Chain      []Epoch           `json:"chain"`
	NodeStates map[int]NodeState `json:"nodeStates"`

	ExpectedRecords       int   `json:"expectedRecords"`
	UniqueRequestIDs      int   `json:"uniqueRequestIds"`
	DuplicateLogEntries   int64 `json:"duplicateLogEntries"`
	LogLengthsEqual       bool  `json:"logLengthsEqual"`
	LogRequestIDSetsEqual bool  `json:"logRequestIdSetsEqual"`
	RecordsIntact         bool  `json:"recordsIntact"`

	DualClean    bool `json:"dualClean"`
	AllSucceeded bool `json:"allSucceeded"`
}

// RunTransferIncident 用真实 goroutine 与墙钟复现题面的对抗负载：
//
//   - 波 A（300 条，RequestID 0..299）钉住旧领导端点 node=1；
//   - 波 B（300 条，RequestID 300..599）钉住新领导端点 node=2；
//   - 两波在 barrier 后并发发压，每条间隔 1ms 把负载铺在约 300ms
//     的窗口上；主协程同时发起 1→2 的安全转移（消息步 2ms，
//     全流程十毫秒量级）。
//
// 修复后的数据面行为：fence 之前到达旧领导的写在 term=1 正常落账；
// fence 之后打到旧端点的写在落账前被 ErrFenced 拒绝，客户端按错误
// 提示透明换路到新领导；打到尚未上任的目标端点的写被 NotLeader
// 拒绝并原地重试。所有 600 个逻辑请求最终成功，台账双写为 0，
// 两个节点日志包含同一组 600 个 RequestID。
func RunTransferIncident() IncidentResult {
	p := LivePolicy()
	c := NewCluster(p, RealClock{})
	cl := NewClient(c)
	ctx := context.Background()
	const perSide = IncidentWritesPerSide

	start := make(chan struct{})
	var wg sync.WaitGroup
	var oldWave, newWave WaveStats

	runWave := func(name string, pinned int, idBase int64, out *WaveStats) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s := WaveStats{
				Name:            name,
				PinnedNode:      pinned,
				FinalNodeCounts: make(map[int]int64),
				PacingMs:        p.WavePaceMs,
			}
			<-start
			t0 := time.Now()
			pace := time.Duration(p.WavePaceMs) * time.Millisecond
			for i := 0; i < perSide; i++ {
				req := WriteRequest{
					RequestID: idBase + int64(i),
					Key:       fmt.Sprintf("%s-%03d", name, i),
				}
				oc, err := cl.WritePinned(ctx, pinned, req)
				s.Requests++
				if err != nil {
					s.ClientFailures++
					continue
				}
				s.Succeeded++
				s.Attempts += int64(oc.Attempts)
				s.RejectionsAbsorbed += int64(oc.Rejections)
				s.FinalNodeCounts[oc.FinalNode]++
				if oc.FinalNode == pinned {
					s.ServedOnPinned++
				}
				if oc.FinalNode == OldLeaderNode && oc.FinalTerm == InitialTerm {
					s.ServedOnOldAtTerm1++
				}
				if pace > 0 {
					time.Sleep(pace)
				}
			}
			s.ElapsedNs = time.Since(t0).Nanoseconds()
			*out = s
		}()
	}

	runWave("old-endpoint", OldLeaderNode, 0, &oldWave)
	runWave("new-endpoint", TargetNode, int64(perSide), &newWave)

	// 放行两波并立即发起转移：发压协程的调度与 1ms 节奏保证
	// 600 条请求与转移的 fence/promote 窗口真实重叠。
	close(start)

	transferStart := time.Now()
	tr, err := c.Transfer(ctx, TargetNode)
	transferElapsed := time.Since(transferStart).Nanoseconds()
	wg.Wait()

	dual := c.Ledger().Snapshot()
	snap := c.Snapshot()
	states := c.NodeStates()
	dupEntries, uniqueIDs, setsEqual, lengthsEqual := scanNodeLogs(c)

	res := IncidentResult{
		Transfer:              tr,
		TransferElapsedNs:     transferElapsed,
		TransferElapsedMs:     float64(transferElapsed) / 1e6,
		WithinDeadline:        transferElapsed <= AcceptDeadlineMs*int64(time.Millisecond),
		DeadlineMs:            AcceptDeadlineMs,
		OldWave:               oldWave,
		NewWave:               newWave,
		TotalRequests:         oldWave.Requests + newWave.Requests,
		TotalSucceeded:        int64(oldWave.Succeeded) + int64(newWave.Succeeded),
		ClientFailures:        oldWave.ClientFailures + newWave.ClientFailures,
		AbsorbedAttempts:      oldWave.RejectionsAbsorbed + newWave.RejectionsAbsorbed,
		Dual:                  dual,
		Chain:                 snap.Chain,
		NodeStates:            states,
		ExpectedRecords:       2 * perSide,
		UniqueRequestIDs:      uniqueIDs,
		DuplicateLogEntries:   dupEntries,
		LogLengthsEqual:       lengthsEqual,
		LogRequestIDSetsEqual: setsEqual,
		RecordsIntact:         uniqueIDs == 2*perSide && dupEntries == 0 && setsEqual && lengthsEqual,
		DualClean:             dual.Clean,
		AllSucceeded: oldWave.ClientFailures == 0 && newWave.ClientFailures == 0 &&
			oldWave.Succeeded == perSide && newWave.Succeeded == perSide,
	}
	if err != nil {
		res.TransferErr = err.Error()
		res.WithinDeadline = false
	}
	return res
}

// scanNodeLogs 核对各节点复制日志：重复 RequestID 数、并集大小、
// 两节点 RequestID 集合是否一致、日志长度是否一致。
func scanNodeLogs(c *Cluster) (duplicateEntries int64, uniqueUnion int, setsEqual bool, lengthsEqual bool) {
	sets := make(map[int]map[int64]struct{}, len(c.order))
	lengths := make(map[int]int, len(c.order))
	union := make(map[int64]struct{})

	for _, id := range c.order {
		n := c.nodes[id]
		n.mu.Lock()
		seen := make(map[int64]int, len(n.Log))
		set := make(map[int64]struct{}, len(n.Log))
		for _, e := range n.Log {
			seen[e.RequestID]++
			set[e.RequestID] = struct{}{}
			union[e.RequestID] = struct{}{}
		}
		lengths[id] = len(n.Log)
		n.mu.Unlock()

		for _, cnt := range seen {
			if cnt > 1 {
				duplicateEntries += int64(cnt - 1)
			}
		}
		sets[id] = set
	}

	uniqueUnion = len(union)
	setsEqual = true
	if len(sets[OldLeaderNode]) != len(sets[TargetNode]) {
		setsEqual = false
	} else {
		for rid := range sets[OldLeaderNode] {
			if _, ok := sets[TargetNode][rid]; !ok {
				setsEqual = false
				break
			}
		}
	}
	lengthsEqual = lengths[OldLeaderNode] == lengths[TargetNode]
	return duplicateEntries, uniqueUnion, setsEqual, lengthsEqual
}
