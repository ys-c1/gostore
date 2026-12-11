package logmatch

import (
	"fmt"
	"sort"
)

// Decision 是领导对一次跟随者应答的结算结论。
type Decision int

const (
	// DecisionAccept 应答有效：锚点任期一致、跟随者确认成功，可推进 matchIndex。
	DecisionAccept Decision = iota
	// DecisionIgnoreStaleTerm 应答任期小于领导任期：过期应答，直接丢弃。
	DecisionIgnoreStaleTerm
	// DecisionStepDown 应答任期更大：领导必须降级，本轮不推进任何匹配水位。
	DecisionStepDown
	// DecisionRejectFailure 跟随者明确拒绝（Success=false），典型即锚点处
	// 任期不符（如索引 1200 处跟随者任期 2、领导任期 3）。必须拒绝且回退。
	DecisionRejectFailure
	// DecisionRejectAnchor 成功标志的应答但其锚点任期/索引与领导日志不符：
	// 伪造或损坏的应答，绝不接受。
	DecisionRejectAnchor
	// DecisionRejectBadEcho 应答回显的锚点与领导实际发出的锚点不一致。
	DecisionRejectBadEcho
	// DecisionRejectRange 应答声称的 MatchIndex 超出领导日志范围。
	DecisionRejectRange
	// DecisionInvalidNode 节点编号越界。
	DecisionInvalidNode
)

// String 返回稳定的机器可读结论名。
func (d Decision) String() string {
	switch d {
	case DecisionAccept:
		return "accept"
	case DecisionIgnoreStaleTerm:
		return "ignore_stale_term"
	case DecisionStepDown:
		return "step_down"
	case DecisionRejectFailure:
		return "reject_failure"
	case DecisionRejectAnchor:
		return "reject_anchor_mismatch"
	case DecisionRejectBadEcho:
		return "reject_bad_echo"
	case DecisionRejectRange:
		return "reject_match_out_of_range"
	case DecisionInvalidNode:
		return "invalid_node"
	default:
		return "unknown"
	}
}

// Label 返回中文口径说明（报告/演示用）。
func (d Decision) Label() string {
	switch d {
	case DecisionAccept:
		return "接受应答并推进匹配"
	case DecisionIgnoreStaleTerm:
		return "任期更小的过期应答，丢弃"
	case DecisionStepDown:
		return "发现更高任期，领导降级"
	case DecisionRejectFailure:
		return "跟随者拒绝（锚点任期不符），拒绝应答并回退"
	case DecisionRejectAnchor:
		return "应答锚点任期与领导日志不符，拒绝"
	case DecisionRejectBadEcho:
		return "应答锚点回显不一致，拒绝"
	case DecisionRejectRange:
		return "匹配索引超出领导日志，拒绝"
	case DecisionInvalidNode:
		return "节点编号非法"
	default:
		return "未知结论"
	}
}

// Ack 是跟随者对一次 AppendEntries 的应答。字段对应 Raft AppendEntriesResponse
// 加上冲突提示，事故脚本、验收测试与生产协调路径都只通过它结算。
type Ack struct {
	Node int
	Term int

	// Success 为跟随者一致性检查与追加是否成功。
	Success bool

	// PrevIndex / PrevTerm 是本次 RPC 的 prevLogIndex/prevLogTerm 回显。
	PrevIndex int
	PrevTerm  int

	// MatchIndex 是成功时跟随者已匹配到的最大索引。
	MatchIndex int

	// ConflictIndex / ConflictTerm 是拒绝时的冲突提示。
	ConflictIndex int
	ConflictTerm  int
}

// Anchor 是领导发给某跟随者的 AppendEntries 锚点。
type Anchor struct {
	PrevIndex int
	PrevTerm  int
}

// Leader 是日志复制的领导侧结算器：持有当前任期、权威日志与每个跟随者的
// matchIndex/nextIndex，并通过唯一入口 HandleAck 结算应答。
//
// 关键安全性质：
//   - 任期不符的应答永远不会推进 matchIndex；
//   - HandleAck 不修改领导日志，领导日志的截断只允许走带提交保护的 Log；
//   - matchIndex 单调不减；提交水位按多数派与当前任期屏障推进。
//
// 非线程安全：由复制协调者的串行临界区驱动（验收场景为单驱动；
// 并发追加一致性在 Log 层面单独保证）。
type Leader struct {
	term  int
	log   *Log
	peers int

	match []int // match[node]：跟随者 node 已确认匹配的最大索引
	next  []int // next[node]：下一条要发送的起始索引
	sent  []Anchor

	accepted  int
	rejected  int
	decisions map[Decision]int
}

// NewLeader 创建一个 peers 个跟随者的领导。nextIndex 初始化为领导日志
// 末尾+1（Raft 选举后的标准初值），matchIndex 初始化为 0。
func NewLeader(term, peers int, log *Log) *Leader {
	if term < 0 {
		term = 0
	}
	l := &Leader{
		term:      term,
		log:       log,
		peers:     peers,
		match:     make([]int, peers),
		next:      make([]int, peers),
		sent:      make([]Anchor, peers),
		decisions: map[Decision]int{},
	}
	last := 0
	if log != nil {
		last = log.LastIndex()
	}
	for i := range l.next {
		l.next[i] = last + 1
	}
	return l
}

// Term 返回领导当前任期。
func (l *Leader) Term() int { return l.term }

// Log 返回领导权威日志。
func (l *Leader) Log() *Log { return l.log }

// Peers 返回跟随者数量。
func (l *Leader) Peers() int { return l.peers }

// Quorum 返回集群（领导+跟随者，共 peers+1 个副本）的严格多数派门槛：
// floor(N/2)+1。5 副本（4 跟随者）时为 3。
func (l *Leader) Quorum() int { return (l.peers+1)/2 + 1 }

// MatchIndex 返回某跟随者的已确认匹配水位。
func (l *Leader) MatchIndex(node int) int {
	if node < 0 || node >= l.peers {
		return -1
	}
	return l.match[node]
}

// NextIndex 返回某跟随者的下一条发送起始索引。
func (l *Leader) NextIndex(node int) int {
	if node < 0 || node >= l.peers {
		return -1
	}
	return l.next[node]
}

// SetNextIndex 显式设置某跟随者的 nextIndex（事故脚本 staging 与
// 回退之外的协调用途）；只允许在 [1, last+1] 内。
func (l *Leader) SetNextIndex(node, idx int) error {
	if node < 0 || node >= l.peers {
		return fmt.Errorf("logmatch: 非法跟随者编号 %d（共 %d 个）", node, l.peers)
	}
	last := l.log.LastIndex()
	if idx < 1 || idx > last+1 {
		return fmt.Errorf("logmatch: nextIndex=%d 超出 [1,%d]", idx, last+1)
	}
	l.next[node] = idx
	return nil
}

// RecordSend 记录实际发出的锚点，供应答回显校验。
func (l *Leader) RecordSend(node int, a Anchor) {
	if node >= 0 && node < l.peers {
		l.sent[node] = a
	}
}

// Counts 返回接受/拒绝计数与各结论分布。
func (l *Leader) Counts() (accepted, rejected int, byDecision map[Decision]int) {
	byDecision = make(map[Decision]int, len(l.decisions))
	for d, n := range l.decisions {
		byDecision[d] = n
	}
	return l.accepted, l.rejected, byDecision
}

// HandleAck 是应答结算的唯一入口。它实现题面要求的硬门：
// 任期不符必须拒绝，且任何被拒绝的应答都不得推进匹配或提交水位。
func (l *Leader) HandleAck(a Ack) Decision {
	if a.Node < 0 || a.Node >= l.peers {
		return l.record(DecisionInvalidNode)
	}

	// 1) 任期规则：更高任期 → 降级；更低任期 → 过期丢弃。
	if a.Term > l.term {
		l.term = a.Term
		// 降级后领导身份失效，匹配水位不再有意义；协调者应重新选举。
		return l.record(DecisionStepDown)
	}
	if a.Term < l.term {
		return l.record(DecisionIgnoreStaleTerm)
	}

	// 2) 回显锚点必须与实际发出的锚点一致（若记录过）。
	if s := l.sent[a.Node]; s != (Anchor{}) &&
		(a.PrevIndex != s.PrevIndex || a.PrevTerm != s.PrevTerm) {
		l.backoff(a.Node, a)
		return l.record(DecisionRejectBadEcho)
	}

	// 3) 锚点必须与领导自己的权威日志在该索引处的任期严格一致。
	//    领导发出的锚点来自自身日志；若应答回显的任期对不上，说明应答
	//    对应的是另一套日志（正是索引 1200 任期不符的情形）。
	v := l.log.CheckAnchor(a.PrevIndex, a.PrevTerm)
	if !v.Matched {
		l.backoff(a.Node, a)
		return l.record(DecisionRejectAnchor)
	}

	// 4) 跟随者明确拒绝：任期/索引一致性检查在跟随者侧失败。
	//    这是事故应答的标准形态（Success=false + ConflictIndex=1200,
	//    ConflictTerm=2）。旧链路在此误接受；新链路拒绝且只回退 next。
	if !a.Success {
		l.backoff(a.Node, a)
		return l.record(DecisionRejectFailure)
	}

	// 5) 成功应答的匹配水位必须落在领导日志范围内，且不得早于锚点。
	last := l.log.LastIndex()
	if a.MatchIndex < a.PrevIndex || a.MatchIndex > last {
		return l.record(DecisionRejectRange)
	}

	// 6) 接受：单调推进该跟随者的 matchIndex。
	if a.MatchIndex > l.match[a.Node] {
		l.match[a.Node] = a.MatchIndex
	}
	l.accepted++
	l.decisions[DecisionAccept]++
	l.advanceCommit()
	return DecisionAccept
}

// backoff 按 Raft 冲突提示把 nextIndex 回退到冲突索引（下一轮从冲突点
// 重发，锚点变为冲突点前一条）。没有有效提示时保守回退一格。
func (l *Leader) backoff(node int, a Ack) {
	target := 0
	switch {
	case a.ConflictIndex > 0:
		target = a.ConflictIndex
	case a.PrevIndex > 0:
		// 失败发生在 prev 锚点：下一轮从该锚点索引本身开始发条目。
		target = a.PrevIndex
	default:
		target = l.next[node] - 1
	}
	if target < 1 {
		target = 1
	}
	if target < l.next[node] {
		l.next[node] = target
	}
}

// advanceCommit 按严格多数派的匹配水位推进提交，并用当前任期屏障保证
// 只提交当前任期的条目（Raft §5.4.2），避免旧任期分叉被误提交。
func (l *Leader) advanceCommit() int {
	if l.log == nil {
		return l.log.CommitIndex()
	}
	votes := make([]int, 0, l.peers+1)
	votes = append(votes, l.log.LastIndex()) // 领导自身完整持有日志
	votes = append(votes, l.match...)
	sort.Ints(votes)
	q := l.Quorum()
	if len(votes) < q {
		return l.log.CommitIndex()
	}
	candidate := votes[len(votes)-q] // 第 q 大水位
	if candidate <= l.log.CommitIndex() {
		return l.log.CommitIndex()
	}
	term, ok := l.log.TermAt(candidate)
	if !ok || term != l.term {
		// 多数派水位指向旧任期条目：不能仅凭计数提交，等待当前任期条目。
		return l.log.CommitIndex()
	}
	return l.log.SetCommit(candidate)
}

func (l *Leader) record(d Decision) Decision {
	l.rejected++
	l.decisions[d]++
	return d
}

// ApplyAppend 在跟随者日志上应用一次“锚点已通过 CheckAnchor”的
// AppendEntries 携带条目：逐条比对，遇到同索引不同任期的冲突后缀就从该
// 索引截断（截断受提交水位保护），然后追加缺失条目；同索引同任期则幂等
// 跳过。返回应用后跟随者的最后索引。
//
// 这是跟随者侧的标准调和动作；在事故修复回放中，它把分叉副本 F 的
// 1200..1500 旧任期后缀替换为领导的权威条目。调用方必须先用真实的
// prevTerm 完成锚点检查，锚点不匹配时不得调用本函数。
func ApplyAppend(f *Log, prevIndex int, entries []Entry) (int, error) {
	if f == nil {
		return 0, ErrBadAnchor
	}
	for i, e := range entries {
		idx := prevIndex + 1 + i
		existing, ok := f.EntryAt(idx)
		if !ok {
			// 从此位置起的剩余条目连续追加。
			if err := f.AppendEntries(entries[i:]); err != nil {
				return f.LastIndex(), err
			}
			return f.LastIndex(), nil
		}
		if existing.Term != e.Term {
			// 冲突点及其后全部以领导条目为准：截断分叉后缀再追加。
			if _, err := f.TruncateFrom(idx); err != nil {
				return f.LastIndex(), err
			}
			if err := f.AppendEntries(entries[i:]); err != nil {
				return f.LastIndex(), err
			}
			return f.LastIndex(), nil
		}
		// 同索引同任期：幂等跳过。
	}
	return f.LastIndex(), nil
}
