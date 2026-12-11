// 本文件在 Timeout/Split 骨架之上实现并发安全的选举-投票-写入内核，
// 用来复现并验收故障场景：三节点集群中两个节点在同一任期各自自投，
// 若投票决策不是原子的，争议节点会在同任期把票投给两边，从而选出
// 两个领导，双领导各自接受写入并互相覆盖。
//
// 正确性支柱：
//  1. 每个投票者的任期/选票状态由 gostore/internal/term 的互斥锁
//     线性一致地保护，同任期对不同候选最多授一票；
//  2. 候选者按法定人数（3 节点为 2）计票，票数来自带序号的决策日志；
//  3. Cluster 维护“任期 -> 已注册领导”的唯一注册表，同任期出现第二个
//     领导即计为 dualLeader 事故（正常路径下不可能触发，是回归探针）；
//  4. 写入带任期+领导注册双重围栏，并经多数派复制后按单调序号应用，
//     过期/冒充领导的写入被拒绝。
package election

import (
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"gostore/internal/quorum"
	"gostore/internal/term"
)

// Role 是节点角色。
type Role int32

const (
	RoleFollower Role = iota
	RoleCandidate
	RoleLeader
)

// String 返回角色中文名，便于报告与日志。
func (r Role) String() string {
	switch r {
	case RoleFollower:
		return "follower"
	case RoleCandidate:
		return "candidate"
	case RoleLeader:
		return "leader"
	default:
		return "unknown"
	}
}

// VoteRequest 是 RequestVote RPC 的请求体。
type VoteRequest struct {
	Term      int
	Candidate int
}

// VoteReply 是 RequestVote RPC 的响应体。
type VoteReply struct {
	Voter   int
	Term    int // 投票者处理后的当前任期（可能高于请求任期）
	Granted bool
}

// Decision 是一次投票决策的线性化记录，Seq 为集群内单调序号。
type Decision struct {
	Seq       uint64
	Voter     int
	Term      int
	Candidate int
	Granted   bool
}

// Entry 是复制日志中的一条写入。
type Entry struct {
	Term  int
	Seq   uint64
	Key   string
	Value string
}

// VoteStats 是投票耗时的固定桶直方图与聚合计数，内存占用有界。
// 桶宽 1µs，最后一个桶统计 >=10ms 的尾部。
type VoteStats struct {
	mu      sync.Mutex
	Calls   int64
	Grants  int64
	Rejects int64
	SumNS   int64
	MaxNS   int64
	Hist    [10001]uint64
}

const histBucketNS = int64(1000) // 1µs

// Observe 记录一次投票决策耗时。
func (s *VoteStats) Observe(d time.Duration, granted bool) {
	ns := d.Nanoseconds()
	s.mu.Lock()
	s.Calls++
	if granted {
		s.Grants++
	} else {
		s.Rejects++
	}
	s.SumNS += ns
	if ns > s.MaxNS {
		s.MaxNS = ns
	}
	b := ns / histBucketNS
	if b > 10000 {
		b = 10000
	}
	s.Hist[b]++
	s.mu.Unlock()
}

// Merge 合并另一份统计（用于汇总各轮集群的 RPC 耗时）。
func (s *VoteStats) Merge(o *VoteStats) {
	if o == nil {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	s.Calls += o.Calls
	s.Grants += o.Grants
	s.Rejects += o.Rejects
	s.SumNS += o.SumNS
	if o.MaxNS > s.MaxNS {
		s.MaxNS = o.MaxNS
	}
	for i, n := range o.Hist {
		s.Hist[i] += n
	}
}

// Percentile 返回 p（0~1）分位耗时。
func (s *VoteStats) Percentile(p float64) time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.Calls == 0 {
		return 0
	}
	target := uint64(p * float64(s.Calls))
	if target == 0 {
		target = 1
	}
	var cum uint64
	for b, n := range s.Hist {
		cum += n
		if cum >= target {
			if b >= 10000 {
				return 10 * time.Millisecond
			}
			return time.Duration(int64(b)*histBucketNS) + time.Microsecond
		}
	}
	return 10 * time.Millisecond
}

// Max 返回最大耗时。
func (s *VoteStats) Max() time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	return time.Duration(s.MaxNS)
}

// Node 是集群中的一个节点。
type Node struct {
	id      int
	cluster *Cluster

	// vote 是权威任期/选票状态，自带锁，所有投票决策都经过它。
	vote *term.State

	mu         sync.Mutex
	role       Role
	candTerm   int
	tally      map[int]bool // 当前竞选任期已计到的票（含自投）
	leaderTerm int          // 成为领导时的任期
	log        []Entry
	kv         map[string]string
}

// Cluster 是一个进程内、直连传输的 N 节点集群。
// 所有方法均可被多个 goroutine 并发调用。
type Cluster struct {
	n int
	q int

	nodes map[int]*Node
	order []int

	stats *VoteStats

	regMu   sync.Mutex
	leaders map[int]map[int]bool // term -> 已注册领导节点集合

	decMu     sync.Mutex
	decisions []Decision
	decSeq    uint64

	dualLeaders     atomic.Int64
	fencedWrites    atomic.Int64
	committedWrites atomic.Int64
	writeErrors     atomic.Int64
	writeSeq        atomic.Uint64
}

// NewCluster 创建 n 个节点的集群，节点 ID 为 1..n。
func NewCluster(n int) *Cluster {
	if n <= 0 {
		n = 3
	}
	c := &Cluster{
		n:       n,
		q:       quorum.Quorum(n),
		nodes:   make(map[int]*Node, n),
		leaders: make(map[int]map[int]bool),
		stats:   &VoteStats{},
	}
	for id := 1; id <= n; id++ {
		c.nodes[id] = &Node{
			id:      id,
			cluster: c,
			vote:    term.New(0), // Term=0, VotedFor=-1
			role:    RoleFollower,
			tally:   map[int]bool{},
			kv:      map[string]string{},
		}
		c.order = append(c.order, id)
	}
	return c
}

// Quorum 返回法定人数。
func (c *Cluster) Quorum() int { return c.q }

// NodeIDs 返回有序节点 ID。
func (c *Cluster) NodeIDs() []int {
	out := make([]int, len(c.order))
	copy(out, c.order)
	return out
}

// Node 返回指定节点。
func (c *Cluster) Node(id int) *Node { return c.nodes[id] }

// Stats 返回投票耗时统计。
func (c *Cluster) Stats() *VoteStats { return c.stats }

// UseStats 替换统计接收器（验收器用来汇总多轮统计）。
func (c *Cluster) UseStats(s *VoteStats) { c.stats = s }

// Counters 返回事故相关计数器快照。
func (c *Cluster) Counters() (dual, fenced, committed, writeErr int64) {
	return c.dualLeaders.Load(), c.fencedWrites.Load(), c.committedWrites.Load(), c.writeErrors.Load()
}

func (c *Cluster) appendDecision(d Decision) Decision {
	c.decMu.Lock()
	c.decSeq++
	d.Seq = c.decSeq
	c.decisions = append(c.decisions, d)
	c.decMu.Unlock()
	return d
}

// RequestVote 处理一次 RequestVote RPC（直连传输：调用方 goroutine 内同步执行）。
// 投票判定完全委托给并发安全的 term.Vote。耗时口径覆盖整个请求处理
// （投票判定 + 一致快照 + 决策日志线性化记录）。
func (c *Cluster) RequestVote(voterID int, req VoteRequest) VoteReply {
	n := c.nodes[voterID]
	if n == nil {
		return VoteReply{Voter: voterID, Term: req.Term}
	}
	start := time.Now()
	granted := term.Vote(n.vote, req.Candidate, req.Term)
	termNow, _ := term.Snapshot(n.vote)
	c.appendDecision(Decision{
		Voter:     voterID,
		Term:      termNow,
		Candidate: req.Candidate,
		Granted:   granted,
	})
	if granted {
		// 授票后该节点处于候选者请求的任期；若它还停留在更旧的领导/候选
		// 角色上，降为 follower（更高任期迫使降级）。
		n.mu.Lock()
		if n.role != RoleFollower && n.leaderTerm != termNow {
			n.role = RoleFollower
		}
		n.mu.Unlock()
	}
	c.stats.Observe(time.Since(start), granted)
	return VoteReply{Voter: voterID, Term: termNow, Granted: granted}
}

// CastSelfVote 让节点在指定任期把票投给自己（候选人的第一步）。
// 若该节点在同一任期已经把票投给了别的候选（例如对方 RPC 先到），
// 返回 false，调用方应放弃本次竞选。
func (c *Cluster) CastSelfVote(id, termNo int) bool {
	n := c.nodes[id]
	if n == nil {
		return false
	}
	start := time.Now()
	ok := term.Vote(n.vote, id, termNo)
	termNow, _ := term.Snapshot(n.vote)
	c.appendDecision(Decision{
		Voter:     id,
		Term:      termNow,
		Candidate: id,
		Granted:   ok,
	})
	if ok {
		n.mu.Lock()
		n.role = RoleCandidate
		n.candTerm = termNo
		n.tally = map[int]bool{id: true}
		n.mu.Unlock()
	}
	c.stats.Observe(time.Since(start), ok)
	return ok
}

// VoteSnapshot 返回某节点当前 (term, votedFor) 的一致快照。
func (c *Cluster) VoteSnapshot(id int) (termNow, votedFor int) {
	n := c.nodes[id]
	if n == nil {
		return 0, -1
	}
	return term.Snapshot(n.vote)
}

// VoterGrantCount 返回某投票者在指定任期内投出的赞成票数量（决策日志审计）。
func (c *Cluster) VoterGrantCount(voter, term int) int {
	c.decMu.Lock()
	defer c.decMu.Unlock()
	n := 0
	for _, d := range c.decisions {
		if d.Granted && d.Voter == voter && d.Term == term {
			n++
		}
	}
	return n
}

// GrantViolation 描述“同一投票者在同一任期把票投给了多个不同候选”的违约。
type GrantViolation struct {
	Voter      int
	Term       int
	Candidates []int
}

// GrantViolations 审计决策日志，返回所有同任期多投违约（修复后应为空）。
func (c *Cluster) GrantViolations() []GrantViolation {
	c.decMu.Lock()
	defer c.decMu.Unlock()
	type key struct{ voter, term int }
	got := map[key]map[int]bool{}
	for _, d := range c.decisions {
		if !d.Granted {
			continue
		}
		k := key{d.Voter, d.Term}
		if got[k] == nil {
			got[k] = map[int]bool{}
		}
		got[k][d.Candidate] = true
	}
	var out []GrantViolation
	for k, cands := range got {
		if len(cands) > 1 {
			v := GrantViolation{Voter: k.voter, Term: k.term}
			for cand := range cands {
				v.Candidates = append(v.Candidates, cand)
			}
			out = append(out, v)
		}
	}
	return out
}

// NodeVoteCount 返回某节点在指定竞选任期已计到的票数（含自投）。
func (c *Cluster) NodeVoteCount(id, term int) int {
	n := c.nodes[id]
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.candTerm != term {
		return 0
	}
	return len(n.tally)
}

// CampaignResult 是一次竞选的结果。
type CampaignResult struct {
	Candidate  int
	Term       int
	SelfVote   bool
	Grants     int // 含自投的总得票
	Won        bool
	LeaderID   int
	HigherTerm int // 响应中出现的更高任期（>0 表示应让步）
	Replies    []VoteReply
}

// Campaign 运行一次完整竞选：自投 -> 并发向所有其他节点发 RequestVote
// -> 计票 -> 达到法定人数则注册领导。两个 Campaign 可在不同 goroutine
// 中以同一任期并发运行，精确复现事故边界。
func (c *Cluster) Campaign(candidateID, term int) CampaignResult {
	n := c.nodes[candidateID]
	res := CampaignResult{Candidate: candidateID, Term: term}
	if n == nil {
		return res
	}
	if !c.CastSelfVote(candidateID, term) {
		res.SelfVote = false
		return res
	}
	res.SelfVote = true

	var replyMu sync.Mutex
	var wg sync.WaitGroup
	for _, pid := range c.order {
		if pid == candidateID {
			continue
		}
		wg.Add(1)
		go func(pid int) {
			defer wg.Done()
			r := c.RequestVote(pid, VoteRequest{Term: term, Candidate: candidateID})
			replyMu.Lock()
			res.Replies = append(res.Replies, r)
			replyMu.Unlock()
			c.recordTally(candidateID, term, r)
		}(pid)
	}
	wg.Wait()

	grants := 1 // 自投
	higher := 0
	for _, r := range res.Replies {
		if r.Term > higher {
			higher = r.Term
		}
		if r.Granted && r.Term <= term {
			grants++
		}
	}
	res.Grants = grants
	res.HigherTerm = higher

	if higher > term {
		// 遇到更高任期，候选者让步。
		n.mu.Lock()
		if n.role == RoleCandidate {
			n.role = RoleFollower
		}
		n.mu.Unlock()
		return res
	}
	if grants >= c.q {
		if c.claimLeader(term, candidateID) {
			res.Won = true
			res.LeaderID = candidateID
		} else {
			// 同任期注册表已有别的领导：双领导事故探针触发。
			c.dualLeaders.Add(1)
		}
	}
	return res
}

func (c *Cluster) recordTally(candidateID, term int, r VoteReply) {
	if !r.Granted || r.Term > term {
		return
	}
	n := c.nodes[candidateID]
	n.mu.Lock()
	if n.candTerm == term {
		n.tally[r.Voter] = true
	}
	n.mu.Unlock()
}

// claimLeader 在任期注册表中登记唯一领导。
// 同一任期已存在不同领导时返回 false（双领导）。
func (c *Cluster) claimLeader(term, id int) bool {
	c.regMu.Lock()
	set := c.leaders[term]
	if set == nil {
		set = map[int]bool{}
		c.leaders[term] = set
	}
	if set[id] {
		c.regMu.Unlock()
		return true
	}
	if len(set) > 0 {
		c.regMu.Unlock()
		return false
	}
	set[id] = true
	c.regMu.Unlock()

	n := c.nodes[id]
	n.mu.Lock()
	n.role = RoleLeader
	n.leaderTerm = term
	n.mu.Unlock()
	return true
}

// RegisteredLeaders 返回某任期已注册的领导集合（副本）。
func (c *Cluster) RegisteredLeaders(term int) []int {
	c.regMu.Lock()
	defer c.regMu.Unlock()
	var out []int
	for id := range c.leaders[term] {
		out = append(out, id)
	}
	return out
}

// ErrFenced 表示写入被任期围栏拒绝（节点不是该任期的唯一合法领导）。
var ErrFenced = fmt.Errorf("election: 写入被任期围栏拒绝：该节点不是当前任期的合法领导")

// ErrNoQuorum 表示复制未达到法定人数。
var ErrNoQuorum = fmt.Errorf("election: 复制未达到法定人数")

// Write 以 (leaderID, term) 身份写入一条 key/value。
// 路径：围栏校验 -> 追加日志 -> 并发? 不，同步逐副本复制 ->
// 达到多数派后按单调序号提交并应用到状态机。
func (c *Cluster) Write(leaderID, term int, key, value string) (uint64, error) {
	n := c.nodes[leaderID]
	if n == nil {
		c.fencedWrites.Add(1)
		return 0, ErrFenced
	}

	// 围栏一：任期领导注册表中必须是且仅是该节点。
	c.regMu.Lock()
	set := c.leaders[term]
	registered := set != nil && set[leaderID] && len(set) == 1
	c.regMu.Unlock()

	// 围栏二：节点自身角色/任期一致。
	n.mu.Lock()
	selfLeader := n.role == RoleLeader && n.leaderTerm == term
	n.mu.Unlock()

	if !registered || !selfLeader {
		c.fencedWrites.Add(1)
		return 0, ErrFenced
	}

	seq := c.writeSeq.Add(1)
	e := Entry{Term: term, Seq: seq, Key: key, Value: value}

	n.mu.Lock()
	n.log = append(n.log, e)
	n.mu.Unlock()

	acks := 1 // 领导自身
	var acked []*Node
	for _, pid := range c.order {
		if pid == leaderID {
			continue
		}
		f := c.nodes[pid]
		if c.appendEntry(pid, e) {
			acks++
			acked = append(acked, f)
		}
	}
	if acks < c.q {
		c.writeErrors.Add(1)
		return seq, ErrNoQuorum
	}

	// 多数派已复制：提交并按序号应用（同步直连模型下所有副本顺序一致）。
	c.apply(n, e)
	for _, f := range acked {
		c.apply(f, e)
	}
	c.committedWrites.Add(1)
	return seq, nil
}

func (c *Cluster) appendEntry(followerID int, e Entry) bool {
	f := c.nodes[followerID]
	curTerm, _ := term.Snapshot(f.vote)
	if e.Term < curTerm {
		return false
	}
	f.mu.Lock()
	f.log = append(f.log, e)
	f.mu.Unlock()
	return true
}

func (c *Cluster) apply(n *Node, e Entry) {
	n.mu.Lock()
	n.kv[e.Key] = e.Value
	n.mu.Unlock()
}

// KVSnapshot 返回某节点状态机的副本。
func (c *Cluster) KVSnapshot(id int) map[string]string {
	n := c.nodes[id]
	n.mu.Lock()
	defer n.mu.Unlock()
	out := make(map[string]string, len(n.kv))
	for k, v := range n.kv {
		out[k] = v
	}
	return out
}

// KVConsistent 判断所有节点的状态机是否完全一致。
func (c *Cluster) KVConsistent() bool {
	var base map[string]string
	for i, id := range c.order {
		snap := c.KVSnapshot(id)
		if i == 0 {
			base = snap
			continue
		}
		if len(snap) != len(base) {
			return false
		}
		for k, v := range base {
			if snap[k] != v {
				return false
			}
		}
	}
	return true
}
