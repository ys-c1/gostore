package raftelect

import (
	"container/heap"
	"math/rand"
	"sort"
)

// randSource 是模拟器使用的随机源最小接口，测试可注入确定性实现。
type randSource interface {
	// Mod63 返回 [0, n) 内的伪随机整数。
	Mod63(n int64) int64
}

// stdRand 包装标准库随机源。
type stdRand struct{ r *rand.Rand }

func (s stdRand) Mod63(n int64) int64 { return s.r.Int63n(n) }

// Role 是节点在选举协议中的角色。
type Role uint8

const (
	Follower Role = iota
	PreCandidate
	Candidate
	Leader
)

func (r Role) String() string {
	switch r {
	case PreCandidate:
		return "pre-candidate"
	case Candidate:
		return "candidate"
	case Leader:
		return "leader"
	default:
		return "follower"
	}
}

// Stats 是一次模拟运行的可观测指标。
type Stats struct {
	// Attempts 是选举轮次（一次 PreVote 试探与其后续正式竞选算同一轮）。
	Attempts int
	// Failed 是未能产生领导者的选举轮次数，即验收口径的“选举失败次数”。
	Failed int
	// LeadersElected 是成功当选的次数。
	LeadersElected int
	// FirstLeaderAtMS 是首个领导者出现的虚拟时间，-1 表示截止时仍无主。
	FirstLeaderAtMS int64
	// LeaderTerms 是每次当选时的任期，按发生顺序记录。
	LeaderTerms []int
	// MaxTerm 是运行期间观察到的最大任期。
	MaxTerm int
}

type node struct {
	id       int
	role     Role
	term     int
	votedFor int
	// preVotedFor 记录当前预期任期（term+1）内已预投的候选者，
	// -1 表示未预投。PreVote 授权与正式投票一样具有排他性，
	// 保证同一任期只有一个候选者能通过预投票，从根源消除选票瓜分。
	preVotedFor int

	timerSeq   int
	deadline   int64
	campaignID int // 正在进行的选举轮次，0 表示无
	preGrants  map[int]bool
	grants     map[int]bool
}

type evKind uint8

const (
	evTick evKind = iota
	evVoteReq
	evVoteResp
	evAppend
)

type event struct {
	at    int64
	seq   uint64
	kind  evKind
	from  int
	to    int
	term  int
	pre   bool
	grant bool
	tsq   int // 定时器版本，过期 tick 直接丢弃
}

type evHeap []event

func (h evHeap) Len() int { return len(h) }
func (h evHeap) Less(i, j int) bool {
	if h[i].at != h[j].at {
		return h[i].at < h[j].at
	}
	return h[i].seq < h[j].seq
}
func (h evHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *evHeap) Push(x any)   { *h = append(*h, x.(event)) }
func (h *evHeap) Pop() any {
	old := *h
	n := len(old)
	e := old[n-1]
	*h = old[:n-1]
	return e
}

// Simulator 是确定性的离散事件选举模拟器：没有真实 goroutine 与睡眠，
// 所有时间都是虚拟毫秒，同一种子逐事件可复现。
type Simulator struct {
	cfg Config
	// rng 采样选举超时；netRNG 采样消息延迟。
	// 分开注入使边界测试可以把网络钉在最坏抖动、同时保留超时随机化。
	rng    randSource
	netRNG randSource

	nodes []*node
	queue evHeap
	seq   uint64
	now   int64

	stats Stats
}

// NewSimulator 构造模拟器并初始化全部节点的随机选举定时器。
func NewSimulator(cfg Config, seed int64) (*Simulator, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	s := &Simulator{
		cfg:    cfg,
		rng:    stdRand{rand.New(rand.NewSource(seed))},
		netRNG: stdRand{rand.New(rand.NewSource(seed ^ 0x9e3779b9))},
		stats:  Stats{FirstLeaderAtMS: -1},
	}
	for i := 0; i < cfg.Nodes; i++ {
		n := &node{id: i, votedFor: -1, preVotedFor: -1}
		s.nodes = append(s.nodes, n)
		s.resetElectionTimer(n)
	}
	return s, nil
}

// newSimulatorUnchecked 复现事故配置（150ms 固定超时 <= 200ms 抖动），
// 仅用于对照实验，绕过 Validate。
func newSimulatorUnchecked(cfg Config, seed int64) *Simulator {
	s := &Simulator{
		cfg:    cfg,
		rng:    stdRand{rand.New(rand.NewSource(seed))},
		netRNG: stdRand{rand.New(rand.NewSource(seed ^ 0x9e3779b9))},
		stats:  Stats{FirstLeaderAtMS: -1},
	}
	for i := 0; i < cfg.Nodes; i++ {
		n := &node{id: i, votedFor: -1, preVotedFor: -1}
		s.nodes = append(s.nodes, n)
		s.resetElectionTimer(n)
	}
	return s
}

func (s *Simulator) sampleTimeout() int {
	span := int64(s.cfg.ElectionMax-s.cfg.ElectionMin) + 1
	return s.cfg.ElectionMin + int(s.rng.Mod63(span))
}

// netDelay 采样一条消息的网络延迟，落在 [0, Jitter]。
func (s *Simulator) netDelay() int64 {
	if s.cfg.Jitter == 0 {
		return 0
	}
	return s.netRNG.Mod63(int64(s.cfg.Jitter) + 1)
}

func (s *Simulator) push(e event) {
	e.seq = s.seq
	s.seq++
	heap.Push(&s.queue, e)
}

func (s *Simulator) resetElectionTimer(n *node) {
	n.timerSeq++
	n.deadline = s.now + int64(s.sampleTimeout())
	s.push(event{at: n.deadline, kind: evTick, to: n.id, tsq: n.timerSeq})
}

func (s *Simulator) resetHeartbeatTimer(n *node) {
	n.timerSeq++
	n.deadline = s.now + int64(s.cfg.Heartbeat)
	s.push(event{at: n.deadline, kind: evTick, to: n.id, tsq: n.timerSeq})
}

func (s *Simulator) send(to int, e event) {
	e.at = s.now + s.netDelay()
	e.to = to
	s.push(e)
}

func (s *Simulator) broadcast(e event) {
	for _, m := range s.nodes {
		if m.id == e.from {
			continue
		}
		s.send(m.id, e)
	}
}

// SynchronizeTimers 把所有节点的选举定时器对齐到同一虚拟时刻，
// 用于“并发选主”对抗测试。
func (s *Simulator) SynchronizeTimers() {
	deadline := s.now + int64(s.cfg.ElectionMin)
	for _, n := range s.nodes {
		n.timerSeq++
		n.deadline = deadline
		s.push(event{at: deadline, kind: evTick, to: n.id, tsq: n.timerSeq})
	}
}

// Now 返回当前虚拟时间（毫秒）。
func (s *Simulator) Now() int64 { return s.now }

// Snapshot 返回某节点当前角色与任期的只读副本。
func (s *Simulator) Snapshot(id int) (Role, int) {
	n := s.nodes[id]
	return n.role, n.term
}

// LeaderTerms 返回观测到的当选任期列表。
func (s *Simulator) LeaderTerms() []int {
	out := make([]int, len(s.stats.LeaderTerms))
	copy(out, s.stats.LeaderTerms)
	return out
}

// RunUntil 推进虚拟时钟直到 deadline（毫秒）或事件耗尽。
func (s *Simulator) RunUntil(deadline int64) Stats {
	for len(s.queue) > 0 {
		e := heap.Pop(&s.queue).(event)
		if e.at > deadline {
			heap.Push(&s.queue, e)
			break
		}
		s.now = e.at
		s.handle(e)
	}
	return s.stats
}

// RunForLeader 推进到首个领导者产生或超时，返回是否成功选主。
func (s *Simulator) RunForLeader(deadline int64) (int, Stats, bool) {
	for len(s.queue) > 0 {
		e := heap.Pop(&s.queue).(event)
		if e.at > deadline {
			heap.Push(&s.queue, e)
			break
		}
		s.now = e.at
		s.handle(e)
		if s.stats.LeadersElected > 0 {
			for _, n := range s.nodes {
				if n.role == Leader {
					return n.id, s.stats, true
				}
			}
		}
	}
	return -1, s.stats, false
}

// Quiesce 推进虚拟时钟直到所有在途消息（非定时器事件）处理完毕，
// 用于断言前等待任期信息在集群内传播收敛。定时器事件被暂时移除、
// 结束后按原时间重新挂回，节点状态机不会被时钟推进触发。
func (s *Simulator) Quiesce() {
	ticks := make([]event, 0)
	msgs := make([]event, 0)
	for len(s.queue) > 0 {
		e := heap.Pop(&s.queue).(event)
		if e.kind == evTick {
			ticks = append(ticks, e)
		} else {
			msgs = append(msgs, e)
		}
	}
	for _, e := range msgs {
		if e.at > s.now {
			s.now = e.at
		}
		s.handle(e)
	}
	for _, e := range ticks {
		s.push(e)
	}
}

func (s *Simulator) handle(e event) {
	switch e.kind {
	case evTick:
		n := s.nodes[e.to]
		if e.tsq != n.timerSeq {
			return // 已被后续重置作废的旧定时器
		}
		s.onTick(n)
	case evVoteReq:
		s.onVoteReq(e)
	case evVoteResp:
		s.onVoteResp(e)
	case evAppend:
		s.onAppend(e)
	}
}

func (s *Simulator) onTick(n *node) {
	switch n.role {
	case Leader:
		s.broadcast(event{kind: evAppend, from: n.id, term: n.term})
		s.resetHeartbeatTimer(n)
	case PreCandidate:
		// PreVote 试探未获多数派：退回跟随者并重新挂选举定时器。
		// 不递增任期、不扰动在位领导者，属于协议正常退避，
		// 不计入选举失败；在途授权若先于新定时器到达仍可激活本轮。
		n.preGrants = nil
		n.role = Follower
		s.resetElectionTimer(n)
	case Candidate:
		// 正式投票未能在超时前凑齐多数派：这才是一次选举失败。
		s.failCampaign(n)
		s.startCampaign(n)
	default:
		s.startCampaign(n)
	}
}

func (s *Simulator) failCampaign(n *node) {
	if n.campaignID == 0 {
		return
	}
	// 只有正式竞选（Candidate）失败才计数；PreVote 试探被更高
	// 任期打断或超时退避都属于协议正常行为，不计选举失败。
	if n.role == Candidate {
		s.stats.Failed++
	}
	n.campaignID = 0
	n.preGrants = nil
	n.grants = nil
}

func (s *Simulator) startCampaign(n *node) {
	s.stats.Attempts++
	n.campaignID = s.stats.Attempts
	// 无论 PreVote 还是正式竞选，都重新挂一个选举超时：
	// 本轮凑不齐多数派时由该定时器触发重试，避免候选者永久卡死。
	s.resetElectionTimer(n)
	if s.cfg.PreVote && n.role == Follower {
		// PreVote：不递增自身任期，先用 term+1 试探多数派。
		n.role = PreCandidate
		n.preGrants = map[int]bool{n.id: true}
		s.broadcast(event{kind: evVoteReq, from: n.id, term: n.term + 1, pre: true})
		// 单节点等集群：自投票即构成多数派，立即转正。
		if len(n.preGrants) >= Quorum(s.cfg.Nodes) {
			n.role = Candidate
			n.term++
			if n.term > s.stats.MaxTerm {
				s.stats.MaxTerm = n.term
			}
			n.votedFor = n.id
			n.preVotedFor = -1
			n.grants = map[int]bool{n.id: true}
			n.preGrants = nil
			s.resetElectionTimer(n)
			s.broadcast(event{kind: evVoteReq, from: n.id, term: n.term})
			if len(n.grants) >= Quorum(s.cfg.Nodes) {
				s.becomeLeader(n)
			}
		}
		return
	}
	n.role = Candidate
	n.term++
	if n.term > s.stats.MaxTerm {
		s.stats.MaxTerm = n.term
	}
	n.votedFor = n.id
	n.grants = map[int]bool{n.id: true}
	s.broadcast(event{kind: evVoteReq, from: n.id, term: n.term})
}

func (s *Simulator) onVoteReq(e event) {
	m := s.nodes[e.to]
	if e.term < m.term {
		s.respond(m, e, false)
		return
	}
	if e.pre {
		// 在位领导者不参与预投票；低任期请求拒绝。
		if m.role == Leader || e.term < m.term {
			s.respond(m, e, false)
			return
		}
		// 同任期的其他预候选者拒绝让位：各自靠随机超时重试，
		// 超时最短者先凑齐多数派，避免互相退避造成全员饿死。
		if m.role == PreCandidate {
			s.respond(m, e, false)
			return
		}
		// PreVote 授权排他：同一预期任期内只预投一个候选者，
		// 保证只有一个候选者能凑齐预投票多数派，杜绝同任期选票瓜分。
		if m.preVotedFor != -1 && m.preVotedFor != e.from {
			s.respond(m, e, false)
			return
		}
		m.preVotedFor = e.from
		s.respond(m, e, true)
		s.resetElectionTimer(m)
		return
	}
	if e.term > m.term {
		if m.campaignID != 0 {
			s.failCampaign(m)
		}
		m.term = e.term
		m.votedFor = -1
		m.preVotedFor = -1
		m.role = Follower
		if m.term > s.stats.MaxTerm {
			s.stats.MaxTerm = m.term
		}
	}
	if e.term == m.term && (m.votedFor == -1 || m.votedFor == e.from) {
		m.votedFor = e.from
		m.role = Follower
		s.respond(m, e, true)
		s.resetElectionTimer(m)
		return
	}
	s.respond(m, e, false)
}

func (s *Simulator) respond(m *node, req event, grant bool) {
	s.send(req.from, event{
		kind:  evVoteResp,
		from:  m.id,
		term:  m.term,
		pre:   req.pre,
		grant: grant,
	})
}

func (s *Simulator) onVoteResp(e event) {
	// 响应送达的目标（e.to）才是竞选发起者。
	n := s.nodes[e.to]
	if e.pre {
		// 候选者可能在响应在途期间超时退避为跟随者；迟到但仍
		// 针对同一预期任期（投票者任期不低于候选者当前任期）的
		// 授权依然有效，重新激活本轮 PreVote。
		if n.role == Follower && e.term >= n.term && n.campaignID != 0 {
			n.role = PreCandidate
			n.preGrants = map[int]bool{n.id: true} // 自投票
		}
		if n.role != PreCandidate {
			return
		}
		if !e.grant {
			// 对端见过更高任期：放弃本轮，降级回跟随者。
			if e.term > n.term {
				s.failCampaign(n)
				n.term = e.term
				n.votedFor = -1
				n.preVotedFor = -1
				n.role = Follower
				if n.term > s.stats.MaxTerm {
					s.stats.MaxTerm = n.term
				}
				s.resetElectionTimer(n)
			}
			return
		}
		n.preGrants[e.from] = true
		if len(n.preGrants) < Quorum(s.cfg.Nodes) {
			return
		}
		// 预投票通过：转正，递增任期发起正式投票，沿用同一选举轮次。
		n.role = Candidate
		n.term++
		if n.term > s.stats.MaxTerm {
			s.stats.MaxTerm = n.term
		}
		n.votedFor = n.id
		n.preVotedFor = -1
		n.grants = map[int]bool{n.id: true}
		n.preGrants = nil
		// 正式竞选独立挂一个选举超时，超时即计失败并重试。
		s.resetElectionTimer(n)
		s.broadcast(event{kind: evVoteReq, from: n.id, term: n.term})
		return
	}
	if n.role != Candidate {
		return
	}
	if !e.grant {
		if e.term > n.term {
			s.failCampaign(n)
			n.term = e.term
			n.votedFor = -1
			n.preVotedFor = -1
			n.role = Follower
			if n.term > s.stats.MaxTerm {
				s.stats.MaxTerm = n.term
			}
			s.resetElectionTimer(n)
		}
		return
	}
	// 授权只在同任期有效；e.from 是投票节点。
	if e.term > n.term {
		return
	}
	if n.grants == nil {
		n.grants = map[int]bool{}
	}
	if !n.grants[e.from] {
		n.grants[e.from] = true
		// 每收到一张新授权就刷新竞选定时器：多数派正在形成，
		// 避免“授权在途、定时器先响”的误判失败。
		// 这也是 etcd/raft 等成熟实现的实际行为。
		s.resetElectionTimer(n)
	}
	if len(n.grants) < Quorum(s.cfg.Nodes) {
		return
	}
	s.becomeLeader(n)
}

func (s *Simulator) becomeLeader(n *node) {
	n.role = Leader
	n.campaignID = 0
	n.grants = nil
	s.stats.LeadersElected++
	s.stats.LeaderTerms = append(s.stats.LeaderTerms, n.term)
	if s.stats.FirstLeaderAtMS < 0 {
		s.stats.FirstLeaderAtMS = s.now
	}
	// 当选立刻发一轮心跳，压住其他节点的选举定时器。
	s.broadcast(event{kind: evAppend, from: n.id, term: n.term})
	s.resetHeartbeatTimer(n)
}

func (s *Simulator) onAppend(e event) {
	m := s.nodes[e.to]
	if e.term < m.term {
		return
	}
	if m.campaignID != 0 {
		s.failCampaign(m)
	}
	if e.term > m.term {
		m.term = e.term
		m.votedFor = -1
		m.preVotedFor = -1
		if m.term > s.stats.MaxTerm {
			s.stats.MaxTerm = m.term
		}
	}
	m.role = Follower
	s.resetElectionTimer(m)
}

// TermsByNode 返回所有节点当前任期的升序快照，用于并发选主一致性断言。
func (s *Simulator) TermsByNode() []int {
	out := make([]int, len(s.nodes))
	for i, n := range s.nodes {
		out[i] = n.term
	}
	sort.Ints(out)
	return out
}
