package transfer

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// Clock 抽象时间：生产演练用 RealClock（墙钟 + 真实睡眠），
// 确定性回放用 VirtualClock（睡眠只推进逻辑毫秒）。
type Clock interface {
	NowMs() int64
	Sleep(d time.Duration)
}

// RealClock 是生产/实时演练时钟。
type RealClock struct{}

// NowMs 返回当前墙钟毫秒。
func (RealClock) NowMs() int64 { return time.Now().UnixMilli() }

// Sleep 真实睡眠。
func (RealClock) Sleep(d time.Duration) {
	if d > 0 {
		time.Sleep(d)
	}
}

// VirtualClock 是单 goroutine 确定性回放时钟：Sleep 只推进逻辑时间。
type VirtualClock struct {
	Now int64
}

// NowMs 返回虚拟当前毫秒。
func (v *VirtualClock) NowMs() int64 { return v.Now }

// Sleep 把虚拟时钟向前推进 d 毫秒（不足 1ms 的部分丢弃）。
func (v *VirtualClock) Sleep(d time.Duration) { v.Now += int64(d / time.Millisecond) }

// 哨兵错误：调用方用 errors.Is 判定边界类别。
var (
	// ErrTargetIsSelf 表示转移目标就是当前领导自身，沿用骨架
	// CanTransfer(leader, target)=leader!=target 的边界口径，立即拒绝。
	ErrTargetIsSelf = errors.New("transfer: 转移目标就是当前领导自身")
	// ErrUnknownNode 表示目标节点不在受管拓扑中。
	ErrUnknownNode = errors.New("transfer: 未知节点编号")
	// ErrFenced 表示写入打到了已被更高任期 fence 降级的旧领导。
	ErrFenced = errors.New("transfer: 旧领导已被更高任期 fence，禁止再写")
	// ErrNotLeader 表示节点当前不是其任期的领导（例如目标尚未上任）。
	ErrNotLeader = errors.New("transfer: 节点当前不是领导")
	// ErrRetryBudget 表示客户端透明重试耗尽仍未遇到可写领导。
	ErrRetryBudget = errors.New("transfer: 客户端透明重试预算耗尽")
)

// LeadershipError 是数据面领导类拒绝，携带错误时刻的任期与
// 现任领导提示，客户端据此换路，实现“转移期间请求失败 0”。
type LeadershipError struct {
	// Kind 是 "fenced" / "not-leader"。
	Kind string
	// Node 是被拒绝的节点。
	Node int
	// Term 是该节点拒绝时所在任期。
	Term int
	// Leader 是错误提示的现任领导编号；-1 表示未知。
	Leader int
	// AtMs 是拒绝发生的（逻辑或墙钟）毫秒。
	AtMs int64
}

// Error 实现 error。
func (e *LeadershipError) Error() string {
	switch e.Kind {
	case "fenced":
		return fmt.Sprintf("%v: node=%d term=%d 已降级，现任领导=%d at=%dms",
			ErrFenced, e.Node, e.Term, e.Leader, e.AtMs)
	default:
		return fmt.Sprintf("%v: node=%d term=%d 角色=跟随者，现任领导=%d at=%dms",
			ErrNotLeader, e.Node, e.Term, e.Leader, e.AtMs)
	}
}

// Is 让 errors.Is(err, ErrFenced/ErrNotLeader) 按 Kind 命中哨兵。
func (e *LeadershipError) Is(target error) bool {
	switch target {
	case ErrFenced:
		return e.Kind == "fenced"
	case ErrNotLeader:
		return e.Kind == "not-leader"
	}
	return false
}

// NodeRole 是节点在当前任期的角色。
type NodeRole int

const (
	// RoleFollower 跟随者（含被 fence 降级的旧领导）。
	RoleFollower NodeRole = iota
	// RoleLeader 该任期唯一领导。
	RoleLeader
)

// Epoch 是一条权威任期纪元：任期号单调连续，每个任期恰有一个领导。
// 并发转移被 transferMu 串行化，因此这条链就是“并发转移观测到的
// 任期一致”的权威来源。
type Epoch struct {
	Term       int    `json:"term"`
	Leader     int    `json:"leader"`
	AtMs       int64  `json:"atMs"`
	Kind       string `json:"kind"` // "initial" | "transfer"
	TransferID int64  `json:"transferId,omitempty"`
}

// LogEntry 是复制日志中的一条已接受写。
type LogEntry struct {
	Index     int64  `json:"index"`
	RequestID int64  `json:"requestId"`
	Key       string `json:"key"`
	Term      int    `json:"term"`
}

// WriteRequest 是一条客户端写请求；RequestID 幂等去重。
type WriteRequest struct {
	RequestID int64
	Key       string
}

// WriteResult 是节点接受一次写后的结果。
type WriteResult struct {
	Node      int   `json:"node"`
	Term      int   `json:"term"`
	Index     int64 `json:"index"`
	Duplicate bool  `json:"duplicate"`
}

// NodeState 是节点状态的一致快照。
type NodeState struct {
	ID           int      `json:"id"`
	Term         int      `json:"term"`
	Role         NodeRole `json:"role"`
	Leader       int      `json:"leader"`
	Fenced       bool     `json:"fenced"`
	LogLength    int      `json:"logLength"`
	AppliedCount int      `json:"appliedCount"`
	ServedWrites int64    `json:"servedWrites"`
	Rejected     int64    `json:"rejected"`
}

// Transition 是一次转移的阶段轨迹（有界，供报告与排障）。
type Transition struct {
	AtMs       int64  `json:"atMs"`
	Phase      string `json:"phase"`
	From       int    `json:"from"`
	To         int    `json:"to"`
	Term       int    `json:"term"`
	TransferID int64  `json:"transferId"`
}

const maxTrail = 128

// Node 是一个模拟副本：带任期/角色、复制日志与幂等表。
type Node struct {
	ID int

	mu sync.Mutex

	Term   int
	Role   NodeRole
	Leader int
	// Fenced 标记本节点作为旧领导已被某次转移的 fence 阶段关闭写门；
	// 若它在后续转移中再次被提升，该标记在 promote 时清除。
	Fenced bool

	Log     []LogEntry
	Applied map[int64]LogEntry

	ServedWrites int64
	Rejected     int64
}

func newNode(id, term int, role NodeRole, leader int) *Node {
	return &Node{
		ID:      id,
		Term:    term,
		Role:    role,
		Leader:  leader,
		Applied: make(map[int64]LogEntry),
	}
}

// snapshotLocked 在持有 n.mu 时拷贝状态。
func (n *Node) snapshotLocked() NodeState {
	return NodeState{
		ID:           n.ID,
		Term:         n.Term,
		Role:         n.Role,
		Leader:       n.Leader,
		Fenced:       n.Fenced,
		LogLength:    len(n.Log),
		AppliedCount: len(n.Applied),
		ServedWrites: n.ServedWrites,
		Rejected:     n.Rejected,
	}
}

// replicate 把一条领导日志条目追加到本副本（幂等：同 RequestID 已存在则跳过）。
// 调用方不需要持有其他节点的锁；Node 自带锁。
func (n *Node) replicate(e LogEntry) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	if _, ok := n.Applied[e.RequestID]; ok {
		return false
	}
	n.Log = append(n.Log, e)
	n.Applied[e.RequestID] = e
	return true
}

// LedgerRecord 是一次“被节点接受”的写的独立台账记录。
type LedgerRecord struct {
	RequestID int64  `json:"requestId"`
	Node      int    `json:"node"`
	Term      int    `json:"term"`
	AtMs      int64  `json:"atMs"`
	Key       string `json:"key"`
}

// DualViolation 记录一个任期内出现两个接受写的领导节点。
type DualViolation struct {
	Term  int   `json:"term"`
	Nodes []int `json:"nodes"`
	AtMs  int64 `json:"atMs"`
}

// DualReport 是双写检测器的结论。
type DualReport struct {
	AcceptedWrites   int64                 `json:"acceptedWrites"`
	TermLeaders      map[int]map[int]int64 `json:"termLeaders"`
	ConflictingTerms int64                 `json:"conflictingTerms"`
	ViolationWrites  int64                 `json:"violationWrites"`
	Violations       []DualViolation       `json:"violations"`
	Clean            bool                  `json:"clean"`
}

// Ledger 独立于节点自报计数，对所有“已接受写”做任期-领导归因，
// 是“双写为 0”的判定依据。
type Ledger struct {
	mu         sync.Mutex
	records    []LedgerRecord
	termNodes  map[int]map[int]int64
	violations []DualViolation
}

func newLedger() *Ledger {
	return &Ledger{termNodes: make(map[int]map[int]int64)}
}

// record 登记一次接受写，并在某任期首次出现第二个接受节点时记一次冲突。
func (l *Ledger) record(r LedgerRecord) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.records = append(l.records, r)
	acceptors := l.termNodes[r.Term]
	if acceptors == nil {
		acceptors = make(map[int]int64)
		l.termNodes[r.Term] = acceptors
	}
	acceptors[r.Node]++
	if len(acceptors) == 2 && len(l.violations) < maxTrail {
		nodes := make([]int, 0, len(acceptors))
		for n := range acceptors {
			nodes = append(nodes, n)
		}
		l.violations = append(l.violations, DualViolation{Term: r.Term, Nodes: nodes, AtMs: r.AtMs})
	}
}

// Snapshot 计算双写结论：凡同一任期有 >1 个节点接受写，
// 该任期内的全部接受写都计入 ViolationWrites。
func (l *Ledger) Snapshot() DualReport {
	l.mu.Lock()
	defer l.mu.Unlock()
	rep := DualReport{
		AcceptedWrites: int64(len(l.records)),
		TermLeaders:    make(map[int]map[int]int64, len(l.termNodes)),
		Violations:     append([]DualViolation(nil), l.violations...),
	}
	for term, nodes := range l.termNodes {
		cp := make(map[int]int64, len(nodes))
		for n, cnt := range nodes {
			cp[n] = cnt
		}
		rep.TermLeaders[term] = cp
		if len(nodes) > 1 {
			rep.ConflictingTerms++
			for _, cnt := range nodes {
				rep.ViolationWrites += cnt
			}
		}
	}
	rep.Clean = rep.ConflictingTerms == 0 && rep.ViolationWrites == 0
	return rep
}

// Records 返回台账全量拷贝（事故规模小，供完整性核对）。
func (l *Ledger) Records() []LedgerRecord {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]LedgerRecord(nil), l.records...)
}

// Cluster 是一个双节点（可扩展）领导转移集群的进程内模型。
//
// 并发模型：
//   - transferMu 串行化所有 Transfer 调用，等价于共识日志对
//     “领导变更”的全序；任期纪元链只在该临界区内追加；
//   - stateMu 保护纪元链快照；
//   - 每个 Node 一把自己的锁保护日志/角色/计数；
//   - 数据面写入不持有 transferMu，因此转移的消息等待期间
//     流量仍在真实并发地到达，fence 前后的重叠由数据面拒绝 +
//     客户端透明重试吸收。
type Cluster struct {
	policy Policy
	clock  Clock

	nodes map[int]*Node
	order []int

	stateMu sync.RWMutex
	chain   []Epoch

	transferMu  sync.Mutex
	transferSeq atomic.Int64

	ledger  *Ledger
	trailMu sync.Mutex
	trail   []Transition
}

// NewCluster 构造题面拓扑：节点 1 是 term=1 的初始领导，节点 2 是跟随者。
func NewCluster(p Policy, clock Clock) *Cluster {
	p = p.withDefaults()
	if clock == nil {
		clock = RealClock{}
	}
	c := &Cluster{
		policy: p,
		clock:  clock,
		nodes:  map[int]*Node{},
		order:  []int{OldLeaderNode, TargetNode},
		ledger: newLedger(),
	}
	c.nodes[OldLeaderNode] = newNode(OldLeaderNode, InitialTerm, RoleLeader, OldLeaderNode)
	c.nodes[TargetNode] = newNode(TargetNode, InitialTerm, RoleFollower, OldLeaderNode)
	c.chain = []Epoch{{Term: InitialTerm, Leader: OldLeaderNode, AtMs: clock.NowMs(), Kind: "initial"}}
	return c
}

// Policy 返回生效策略。
func (c *Cluster) Policy() Policy { return c.policy }

// Clock 返回时钟（演练/测试用）。
func (c *Cluster) Clock() Clock { return c.clock }

// Ledger 返回双写台账。
func (c *Cluster) Ledger() *Ledger { return c.ledger }

// ClusterSnapshot 是任期链的一致拷贝。
type ClusterSnapshot struct {
	Chain  []Epoch `json:"chain"`
	Term   int     `json:"term"`
	Leader int     `json:"leader"`
}

// Snapshot 返回当前权威任期链的一致快照。
func (c *Cluster) Snapshot() ClusterSnapshot {
	c.stateMu.RLock()
	defer c.stateMu.RUnlock()
	chain := append([]Epoch(nil), c.chain...)
	head := chain[len(chain)-1]
	return ClusterSnapshot{Chain: chain, Term: head.Term, Leader: head.Leader}
}

// Leader 返回当前权威领导编号。
func (c *Cluster) Leader() int { return c.Snapshot().Leader }

// Term 返回当前权威任期。
func (c *Cluster) Term() int { return c.Snapshot().Term }

// NodeState 返回单个节点的状态快照。
func (c *Cluster) NodeState(id int) (NodeState, bool) {
	n, ok := c.nodes[id]
	if !ok {
		return NodeState{}, false
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.snapshotLocked(), true
}

// NodeStates 返回全部节点状态快照（按固定顺序）。
func (c *Cluster) NodeStates() map[int]NodeState {
	out := make(map[int]NodeState, len(c.nodes))
	for _, id := range c.order {
		if n, ok := c.nodes[id]; ok {
			n.mu.Lock()
			out[id] = n.snapshotLocked()
			n.mu.Unlock()
		}
	}
	return out
}

// Trail 返回有界阶段轨迹拷贝。
func (c *Cluster) Trail() []Transition {
	c.trailMu.Lock()
	defer c.trailMu.Unlock()
	return append([]Transition(nil), c.trail...)
}

func (c *Cluster) appendTrail(t Transition) {
	c.trailMu.Lock()
	c.trail = append(c.trail, t)
	if len(c.trail) > maxTrail {
		c.trail = c.trail[len(c.trail)-maxTrail:]
	}
	c.trailMu.Unlock()
}

// TransferResult 是一次成功转移的完整时序证据。
type TransferResult struct {
	TransferID       int64  `json:"transferId"`
	From             int    `json:"from"`
	To               int    `json:"to"`
	OldTerm          int    `json:"oldTerm"`
	NewTerm          int    `json:"newTerm"`
	StartedAtMs      int64  `json:"startedAtMs"`
	CatchUpAtMs      int64  `json:"catchUpAtMs"`
	FencedAtMs       int64  `json:"fencedAtMs"`
	PromotedAtMs     int64  `json:"promotedAtMs"`
	CompletedAtMs    int64  `json:"completedAtMs"`
	LogicalElapsedMs int64  `json:"logicalElapsedMs"`
	CatchUpEntries   int    `json:"catchUpEntries"`
	Status           string `json:"status"`
}

// Transfer 执行一次严格有序的领导转移：
//
//  0. 校验目标存在且不是当前领导自身（自身边界立即返回 ErrTargetIsSelf，
//     不等待任何超时、不 bump 任期）；
//  1. catch-up：把旧领导日志前缀补齐到目标（同步复制模型下通常为 0，
//     因为每条写都已同步复制）；
//  2. fence：旧领导原子地看到新任期并降级，写门关闭——此后它的所有
//     写请求都在落账前被拒绝（ErrFenced），从根上消除“旧领导还在收写”；
//  3. promote：目标在新任期成为唯一领导，纪元链原子追加
//     {NewTerm, To}，新写门打开；
//  4. ack：回读链头与节点状态核对，返回时序结果。
//
// 阶段 2 先于阶段 3 完成，因此任何时刻都不可能有两个节点同时是
// 同一任期的领导；阶段之间的“无领导窗口”由客户端透明重试吸收，
// 对调用方表现为 0 失败。
//
// 所有并发 Transfer 在 transferMu 上全序化，故并发转移观测到的
// 任期号严格连续、任期-领导配对全局唯一。
func (c *Cluster) Transfer(ctx context.Context, target int) (*TransferResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	c.transferMu.Lock()
	defer c.transferMu.Unlock()

	snap := c.Snapshot()
	head := snap.Chain[len(snap.Chain)-1]

	if _, ok := c.nodes[target]; !ok {
		return nil, fmt.Errorf("%w: node=%d", ErrUnknownNode, target)
	}
	if target == head.Leader {
		// 题面点名的边界：目标即当前领导自身。与 CanTransfer 口径一致，
		// 立即拒绝；不进入任何协议阶段，不推进任期。
		return nil, fmt.Errorf("%w: leader=%d target=%d", ErrTargetIsSelf, head.Leader, target)
	}

	from := head.Leader
	oldTerm := head.Term
	newTerm := oldTerm + 1
	id := c.transferSeq.Add(1)
	start := c.clock.NowMs()
	tr := &TransferResult{
		TransferID:  id,
		From:        from,
		To:          target,
		OldTerm:     oldTerm,
		NewTerm:     newTerm,
		StartedAtMs: start,
		Status:      "completed",
	}

	// 阶段 1：日志追赶（一次同步 AppendEntries 往返）。
	c.clock.Sleep(c.policy.rpcDelay())
	tr.CatchUpEntries = c.catchUp(from, target)
	tr.CatchUpAtMs = c.clock.NowMs()
	c.appendTrail(Transition{AtMs: tr.CatchUpAtMs, Phase: "catch-up", From: from, To: target, Term: newTerm, TransferID: id})
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	// 阶段 2：fence 旧领导。这是双写防护的线性化点：
	// 旧领导降级后，NodeWrite 在角色检查处即被拒绝，不可能再落账。
	c.clock.Sleep(c.policy.rpcDelay())
	c.fenceNode(from, newTerm, target, id)
	tr.FencedAtMs = c.clock.NowMs()
	c.appendTrail(Transition{AtMs: tr.FencedAtMs, Phase: "fence-old-leader", From: from, To: target, Term: newTerm, TransferID: id})
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	// 阶段 3：提升目标并发布新任期纪元（链追加与发布在 stateMu 内完成）。
	c.clock.Sleep(c.policy.rpcDelay())
	c.promoteNode(target, newTerm, id)
	promotedAt := c.clock.NowMs()
	c.stateMu.Lock()
	c.chain = append(c.chain, Epoch{
		Term:       newTerm,
		Leader:     target,
		AtMs:       promotedAt,
		Kind:       "transfer",
		TransferID: id,
	})
	c.stateMu.Unlock()
	tr.PromotedAtMs = promotedAt
	c.appendTrail(Transition{AtMs: promotedAt, Phase: "promote-target", From: from, To: target, Term: newTerm, TransferID: id})
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	// 阶段 4：ack 核对。
	c.clock.Sleep(c.policy.rpcDelay())
	tr.CompletedAtMs = c.clock.NowMs()
	tr.LogicalElapsedMs = tr.CompletedAtMs - start

	now := c.Snapshot()
	if now.Term != newTerm || now.Leader != target {
		return nil, fmt.Errorf("transfer ack mismatch: chain head=(term=%d leader=%d) want=(%d,%d)",
			now.Term, now.Leader, newTerm, target)
	}
	if st, ok := c.NodeState(target); !ok || st.Role != RoleLeader || st.Term != newTerm {
		return nil, fmt.Errorf("transfer ack mismatch: target state=%+v", st)
	}
	return tr, nil
}

// catchUp 把 from 节点日志中 target 缺失的前缀补齐。先拷贝源日志再
// 单独锁目标，避免同时持有两把节点锁。
func (c *Cluster) catchUp(from, to int) int {
	src := c.nodes[from]
	dst := c.nodes[to]

	src.mu.Lock()
	prefix := append([]LogEntry(nil), src.Log...)
	src.mu.Unlock()

	dst.mu.Lock()
	defer dst.mu.Unlock()
	added := 0
	for _, e := range prefix {
		if _, ok := dst.Applied[e.RequestID]; ok {
			continue
		}
		dst.Log = append(dst.Log, e)
		dst.Applied[e.RequestID] = e
		added++
	}
	return added
}

// fenceNode 让旧领导原子地进入更高任期的跟随者状态并关闭写门。
func (c *Cluster) fenceNode(id, newTerm, leader int, transferID int64) {
	n := c.nodes[id]
	n.mu.Lock()
	defer n.mu.Unlock()
	n.Term = newTerm
	n.Role = RoleFollower
	n.Leader = leader
	n.Fenced = true
	_ = transferID
}

// promoteNode 把目标原子提升为新任期唯一领导并打开写门。
func (c *Cluster) promoteNode(id, newTerm int, transferID int64) {
	n := c.nodes[id]
	n.mu.Lock()
	defer n.mu.Unlock()
	n.Term = newTerm
	n.Role = RoleLeader
	n.Leader = id
	n.Fenced = false
	_ = transferID
}

// NodeWrite 是数据面唯一接受写的入口。节点只有在“自己是当前任期
// 领导且未被 fence”时才应用并登记台账；其余情况返回 LeadershipError，
// 绝不记录为已接受写——双写检测器因此不可能在正确路径上看到冲突。
func (c *Cluster) NodeWrite(nodeID int, req WriteRequest, atMs int64) (WriteResult, error) {
	n, ok := c.nodes[nodeID]
	if !ok {
		return WriteResult{}, fmt.Errorf("%w: node=%d", ErrUnknownNode, nodeID)
	}

	n.mu.Lock()
	if n.Role != RoleLeader {
		kind := "not-leader"
		if n.Fenced {
			kind = "fenced"
		}
		n.Rejected++
		term, leader := n.Term, n.Leader
		n.mu.Unlock()
		return WriteResult{}, &LeadershipError{
			Kind:   kind,
			Node:   nodeID,
			Term:   term,
			Leader: leader,
			AtMs:   atMs,
		}
	}

	if existing, dup := n.Applied[req.RequestID]; dup {
		// 幂等重试：同一 RequestID 已应用，返回原结果，不重复落账。
		term := n.Term
		n.mu.Unlock()
		return WriteResult{Node: nodeID, Term: term, Index: existing.Index, Duplicate: true}, nil
	}

	entry := LogEntry{
		Index:     int64(len(n.Log) + 1),
		RequestID: req.RequestID,
		Key:       req.Key,
		Term:      n.Term,
	}
	n.Log = append(n.Log, entry)
	n.Applied[req.RequestID] = entry
	n.ServedWrites++
	term := n.Term

	// 同步复制到其余副本：在持有本领导节点锁期间完成，保证同一领导
	// 的条目按追加顺序到达跟随者（锁顺序恒为“领导节点锁 → 跟随者
	// 节点锁”，与 Transfer 各阶段只单锁一个节点的路径不会形成死锁）。
	for _, id := range c.order {
		if id == nodeID {
			continue
		}
		if f, ok := c.nodes[id]; ok {
			f.replicate(entry)
		}
	}
	n.mu.Unlock()

	c.ledger.record(LedgerRecord{
		RequestID: req.RequestID,
		Node:      nodeID,
		Term:      term,
		AtMs:      atMs,
		Key:       req.Key,
	})
	return WriteResult{Node: nodeID, Term: term, Index: entry.Index}, nil
}

// Outcome 是一次客户端逻辑写（含内部透明重试）的最终结果。
type Outcome struct {
	RequestID  int64 `json:"requestId"`
	Attempts   int   `json:"attempts"`
	Rejections int   `json:"rejectionsAbsorbed"`
	FinalNode  int   `json:"finalNode"`
	FinalTerm  int   `json:"finalTerm"`
	Duplicate  bool  `json:"duplicate"`
}

// Client 是带领导感知的写客户端：遇到 fence/NotLeader 时按错误提示
// 换路或在原端点等待上任，重试对调用方透明，从而把转移窗口内的
// 领导切换尝试失败全部吸收为“内部尝试”，客户端可见失败为 0。
type Client struct {
	c     *Cluster
	p     Policy
	clock Clock
}

// NewClient 构造使用集群同一策略/时钟的客户端。
func NewClient(c *Cluster) *Client {
	return &Client{c: c, p: c.Policy(), clock: c.Clock()}
}

// Write 经集群当前权威领导写；每次重试都重新解析领导。
func (cl *Client) Write(ctx context.Context, req WriteRequest) (Outcome, error) {
	return cl.loop(ctx, req, 0, false)
}

// WritePinned 先把请求发到指定端点（事故中“旧领导端点”/“新领导端点”
// 各 300 条的口径），被 fence 后跟随错误提示换路，未上任时在原端点
// 短暂等待重试。
func (cl *Client) WritePinned(ctx context.Context, pinned int, req WriteRequest) (Outcome, error) {
	return cl.loop(ctx, req, pinned, true)
}

// loop 是两种写入口共用的重试循环。路由以集群权威任期链
// （c.Leader()）为准；节点错误里的 Leader 提示在 fence/promote
// 间隙可能瞬时陈旧，只用于诊断，不直接驱动换路。
//
// 关键稳健性：任何领导类拒绝（fenced / not-leader）后都退避再重试，
// 绝不在两个正处于切换间隙的节点之间无睡眠高速乒乓——否则会在
// 毫秒级窗口内耗尽尝试预算，把本可透明吸收的切换变成客户端失败。
// 重试同时受尝试上限与总时长预算约束，而一次转移本身只有毫秒级。
func (cl *Client) loop(ctx context.Context, req WriteRequest, pinned int, keepPinned bool) (Outcome, error) {
	out := Outcome{RequestID: req.RequestID}
	startMs := cl.clock.NowMs()

	pinLeft := cl.p.PinnedRetries
	if !keepPinned {
		pinLeft = 0
	}

	for attempt := 0; attempt < cl.p.RetryMax; attempt++ {
		if err := ctx.Err(); err != nil {
			return out, err
		}
		if cl.p.RetryDeadlineMs > 0 && cl.clock.NowMs()-startMs >= cl.p.RetryDeadlineMs {
			return out, fmt.Errorf("%w: request=%d after %d attempts",
				ErrRetryBudget, req.RequestID, out.Attempts)
		}

		// 每轮重新解析权威领导；钉住模式下前 PinnedRetries 次
		// 仍打指定端点（覆盖“目标正在上任”的窗口）。
		target := cl.c.Leader()
		if pinLeft > 0 {
			target = pinned
		}

		res, err := cl.c.NodeWrite(target, req, cl.clock.NowMs())
		out.Attempts++
		if err == nil {
			out.FinalNode = res.Node
			out.FinalTerm = res.Term
			out.Duplicate = res.Duplicate
			return out, nil
		}

		var le *LeadershipError
		if !errors.As(err, &le) {
			// 非领导类错误（如未知节点）不做盲目重试。
			return out, err
		}
		out.Rejections++

		// 钉住端点遇到 fence 说明它的领导任期已经结束，立即放弃钉住；
		// 仅 not-leader 且仍在钉住预算内时继续原地等待上任。
		if pinLeft > 0 && le.Kind != "fenced" {
			pinLeft--
		} else {
			pinLeft = 0
		}

		cl.clock.Sleep(cl.p.backoff())
	}

	return out, fmt.Errorf("%w: request=%d attempts=%d", ErrRetryBudget, req.RequestID, out.Attempts)
}
