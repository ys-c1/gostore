package transfer

import "fmt"

// LegacyNode 是事故中旧转移逻辑下的节点：没有任期屏障，
// 只要自己认为是领导就接受写。
type LegacyNode struct {
	ID       int
	Term     int
	IsLeader bool
	Accepted int64
}

// LegacyCluster 忠实复刻题面事故里的缺陷转移行为，只用于在同一份
// 事故负载上复现坏指标，作为验收负载“有区分度”的对照模型。
//
// 三个缺陷直接对应题面现象：
//   - 发起转移后，目标收到请求立即“上任”并自封领导，但协议没有
//     任何 fence/任期推进，旧领导既不知道新任期也没有降级，
//     于是两个节点在同一任期同时收写（两处各 300 条）；
//   - 转移确认（Ack）路径从未接通，State.Acked 永远为 false；
//   - 完成判定沿用骨架 State.Done：只有走到 TimeoutMs=30000
//     才按超时返回完成——即“发起后 30 秒仍未完成”。
//
// 该模型按单 goroutine 顺序驱动（确定性回放），不自带锁。
type LegacyCluster struct {
	State State

	Old *LegacyNode
	New *LegacyNode

	// TargetPromotedAtMs 目标自封领导的逻辑时刻。
	TargetPromotedAtMs int64
	// CompletedAtMs 旧转移被 Done 判完成的时刻；-1 表示尚未。
	CompletedAtMs int64
	// CompletedByTimeout 是否仅靠超时完成（Acked 始终 false）。
	CompletedByTimeout bool
}

// NewLegacyCluster 构造事故初始状态：旧节点 1 是 term=1 领导，
// 目标节点 2 还是跟随者；转移超时口径 30000ms。
func NewLegacyCluster() *LegacyCluster {
	return &LegacyCluster{
		State: State{
			Leader:    OldLeaderNode,
			Target:    TargetNode,
			Acked:     false,
			TimeoutMs: int(LegacyTimeoutMs),
		},
		Old:                &LegacyNode{ID: OldLeaderNode, Term: InitialTerm, IsLeader: true},
		New:                &LegacyNode{ID: TargetNode, Term: InitialTerm, IsLeader: false},
		TargetPromotedAtMs: -1,
		CompletedAtMs:      -1,
	}
}

// Initiate 发起旧转移。缺陷行为：目标立刻自封领导（同一任期），
// 旧领导保持领导身份继续收写；没有任何确认消息会把 Acked 置真。
func (l *LegacyCluster) Initiate(atMs int64) {
	l.TargetPromotedAtMs = atMs
	l.New.IsLeader = true
	// 注意：l.Old.IsLeader 仍为 true，且两个节点 Term 都是 InitialTerm。
}

// Write 以旧数据面路径写指定节点：只要该节点自认为领导就接受。
// 没有 fence 检查、没有重试、没有任期归因。
func (l *LegacyCluster) Write(node int, atMs int64) error {
	switch node {
	case OldLeaderNode:
		if !l.Old.IsLeader {
			return fmt.Errorf("legacy: old leader %d not leader at %dms", node, atMs)
		}
		l.Old.Accepted++
	case TargetNode:
		if !l.New.IsLeader {
			return fmt.Errorf("legacy: target %d not promoted at %dms", node, atMs)
		}
		l.New.Accepted++
	default:
		return fmt.Errorf("legacy: unknown node %d", node)
	}
	return nil
}

// Tick 在逻辑时刻 atMs 推进旧转移完成判定，直接复用骨架 Done 谓词。
// 返回 Done 的结果；只有超时路径会使它变 true。
func (l *LegacyCluster) Tick(atMs int) bool {
	done := Done(l.State, atMs)
	if done && l.CompletedAtMs < 0 {
		l.CompletedAtMs = int64(atMs)
		l.CompletedByTimeout = !l.State.Acked
	}
	return done
}

// LegacyIncidentResult 是旧模型事故回放的全部可判定证据。
type LegacyIncidentResult struct {
	TimeoutMs               int64         `json:"timeoutMs"`
	ProbeBeforeTimeoutMs    int64         `json:"probeBeforeTimeoutMs"`
	IncompleteBeforeTimeout bool          `json:"incompleteBeforeTimeout"`
	InitiatedAtMs           int64         `json:"initiatedAtMs"`
	TargetPromotedAtMs      int64         `json:"targetPromotedAtMs"`
	Acked                   bool          `json:"acked"`
	CompletedAtMs           int64         `json:"completedAtMs"`
	CompletedByTimeout      bool          `json:"completedByTimeout"`
	OldWrites               int64         `json:"oldWrites"`
	NewWrites               int64         `json:"newWrites"`
	TotalWrites             int64         `json:"totalWrites"`
	DualConflictingTerms    int64         `json:"dualConflictingTerms"`
	DualViolationWrites     int64         `json:"dualViolationWrites"`
	TermAcceptors           map[int][]int `json:"termAcceptors"`
	OldAcceptedAtTerm       map[int]int64 `json:"oldAcceptedAtTerm"`
	NewAcceptedAtTerm       map[int]int64 `json:"newAcceptedAtTerm"`
}

// RunLegacyIncident 在确定性虚拟时间上完整回放题面事故：
//
//   - t=0 发起转移，目标立即上任（同任期，无 fence）；
//   - 300 对写请求按每 100ms 一对均匀落在 t=0..29900，
//     旧领导端点与新领导端点各收 300 条；
//   - t=29999 用骨架 Done 判定仍未完成；
//   - t=30000 Done 经超时路径判完成，Acked=false。
//
// 双写归因：term=1 下有两个接受节点，600 条写全部属于双写冲突。
func RunLegacyIncident() LegacyIncidentResult {
	lc := NewLegacyCluster()
	const n = IncidentWritesPerSide

	lc.Initiate(0)

	oldTermCounts := map[int]int64{InitialTerm: 0}
	newTermCounts := map[int]int64{InitialTerm: 0}
	termAcceptors := map[int]map[int]int64{InitialTerm: {}}

	for i := 0; i < n; i++ {
		at := i * int(IncidentWriteStepMs)
		if err := lc.Write(OldLeaderNode, int64(at)); err != nil {
			panic(fmt.Sprintf("legacy old write failed: %v", err))
		}
		if err := lc.Write(TargetNode, int64(at)); err != nil {
			panic(fmt.Sprintf("legacy new write failed: %v", err))
		}
		oldTermCounts[InitialTerm]++
		newTermCounts[InitialTerm]++
		termAcceptors[InitialTerm][OldLeaderNode]++
		termAcceptors[InitialTerm][TargetNode]++
		// 旧转移的确认永远不来；每拍只更新完成判定。
		lc.Tick(at)
	}

	incomplete := !Done(lc.State, int(LegacyIncompleteProbeMs))
	doneAtTimeout := lc.Tick(int(LegacyTimeoutMs))
	if !doneAtTimeout {
		panic("legacy Done at TimeoutMs must be true by skeleton semantics")
	}

	conflictTerms := int64(0)
	violationWrites := int64(0)
	acceptorList := map[int][]int{}
	for term, nodes := range termAcceptors {
		if len(nodes) > 1 {
			conflictTerms++
			for _, cnt := range nodes {
				violationWrites += cnt
			}
		}
		ids := make([]int, 0, len(nodes))
		for id := range nodes {
			ids = append(ids, id)
		}
		acceptorList[term] = ids
	}

	return LegacyIncidentResult{
		TimeoutMs:               LegacyTimeoutMs,
		ProbeBeforeTimeoutMs:    LegacyIncompleteProbeMs,
		IncompleteBeforeTimeout: incomplete,
		InitiatedAtMs:           0,
		TargetPromotedAtMs:      lc.TargetPromotedAtMs,
		Acked:                   lc.State.Acked,
		CompletedAtMs:           lc.CompletedAtMs,
		CompletedByTimeout:      lc.CompletedByTimeout,
		OldWrites:               lc.Old.Accepted,
		NewWrites:               lc.New.Accepted,
		TotalWrites:             lc.Old.Accepted + lc.New.Accepted,
		DualConflictingTerms:    conflictTerms,
		DualViolationWrites:     violationWrites,
		TermAcceptors:           acceptorList,
		OldAcceptedAtTerm:       oldTermCounts,
		NewAcceptedAtTerm:       newTermCounts,
	}
}
