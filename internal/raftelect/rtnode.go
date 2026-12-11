package raftelect

import (
	"math/rand"
	"sync"
	"time"
)

// rtMsg 是实时节点之间的消息。
type rtMsg struct {
	kind  evKind
	from  int
	term  int
	pre   bool
	grant bool
}

// rtNetwork 是带单向抖动延迟的进程内网络：每条消息独立 sleep
// [0, Jitter] 毫秒后投递，模拟验收场景中的 200ms 网络抖动。
type rtNetwork struct {
	mu     sync.Mutex
	ch     map[int]chan rtMsg
	jitter time.Duration
	rng    *rand.Rand
}

func newRTNetwork(nodes, jitterMS int, rng *rand.Rand) *rtNetwork {
	net := &rtNetwork{
		ch:     make(map[int]chan rtMsg, nodes),
		jitter: time.Duration(jitterMS) * time.Millisecond,
		rng:    rng,
	}
	for i := 0; i < nodes; i++ {
		net.ch[i] = make(chan rtMsg, 1024)
	}
	return net
}

func (n *rtNetwork) delay() time.Duration {
	if n.jitter <= 0 {
		return 0
	}
	n.mu.Lock()
	d := time.Duration(n.rng.Int63n(int64(n.jitter) + 1))
	n.mu.Unlock()
	return d
}

// send 不阻塞调用方：延迟在独立 goroutine 中消耗，队列满则丢弃，
// 与真实网络丢包语义一致。
func (n *rtNetwork) send(to int, m rtMsg) {
	go func() {
		if d := n.delay(); d > 0 {
			time.Sleep(d)
		}
		n.mu.Lock()
		ch := n.ch[to]
		n.mu.Unlock()
		if ch == nil {
			return
		}
		select {
		case ch <- m:
		default:
		}
	}()
}

// rtNode 是实时选举节点：单 goroutine 串行处理所有状态变更，
// 定时器与网络消息汇聚到同一 select，天然无数据竞争。
type rtNode struct {
	id  int
	cfg Config
	net *rtNetwork
	rng *rand.Rand

	role        Role
	term        int
	votedFor    int
	preVotedFor int // 当前预期任期内已预投的候选者，-1 表示未预投
	preGrants   map[int]bool
	grants      map[int]bool

	events chan rtMsg
	timer  *time.Timer

	attempts int
	failed   int
}

// RTStats 是实时集群的运行指标。
type RTStats struct {
	Attempts       int
	Failed         int
	LeadersElected int
	LeaderID       int
	LeaderTerm     int
}

// Cluster 是一组实时选举节点与它们共享的抖动网络。
type Cluster struct {
	cfg      Config
	net      *rtNetwork
	nodes    []*rtNode
	wg       sync.WaitGroup
	mu       sync.RWMutex
	stop     chan struct{}
	stopOnce sync.Once
}

// NewCluster 启动一个实时集群。
func NewCluster(cfg Config, seed int64) (*Cluster, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	net := newRTNetwork(cfg.Nodes, cfg.Jitter, rand.New(rand.NewSource(seed^0x5eed)))
	c := &Cluster{
		cfg:  cfg,
		net:  net,
		stop: make(chan struct{}),
	}
	for i := 0; i < cfg.Nodes; i++ {
		c.nodes = append(c.nodes, &rtNode{
			id:          i,
			cfg:         cfg,
			net:         net,
			rng:         rand.New(rand.NewSource(seed + int64(i)*1_000_003)),
			votedFor:    -1,
			preVotedFor: -1,
			events:      net.ch[i],
		})
	}
	for _, n := range c.nodes {
		c.wg.Add(1)
		go n.run(c)
	}
	return c, nil
}

// Stop 关闭集群并等待全部节点退出。
func (c *Cluster) Stop() {
	c.stopOnce.Do(func() { close(c.stop) })
	c.wg.Wait()
}

// WaitLeader 在 timeout 内等待唯一领导者，返回其 ID 与指标；超时返回 ok=false。
func (c *Cluster) WaitLeader(timeout time.Duration) (RTStats, bool) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if id, term, ok := c.currentLeader(); ok {
			return c.snapshotStats(id, term), true
		}
		time.Sleep(5 * time.Millisecond)
	}
	return c.snapshotStats(-1, -1), false
}

func (c *Cluster) currentLeader() (int, int, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	leaders, id, term := 0, -1, -1
	for _, n := range c.nodes {
		if n.role == Leader {
			leaders++
			id, term = n.id, n.term
		}
	}
	return id, term, leaders == 1
}

func (c *Cluster) snapshotStats(leaderID, leaderTerm int) RTStats {
	c.mu.RLock()
	defer c.mu.RUnlock()
	st := RTStats{LeaderID: leaderID, LeaderTerm: leaderTerm}
	for _, n := range c.nodes {
		st.Attempts += n.attempts
		st.Failed += n.failed
		if n.role == Leader {
			st.LeadersElected++
		}
	}
	return st
}

// StableFor 确认唯一领导者在 d 内稳定存续（无重新选举、无主窗口）。
func (c *Cluster) StableFor(d time.Duration) bool {
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if _, _, ok := c.currentLeader(); !ok {
			return false
		}
		time.Sleep(10 * time.Millisecond)
	}
	return true
}

// Terms 返回所有节点当前任期的快照，用于并发选主的任期一致性断言。
func (c *Cluster) Terms() []int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make([]int, len(c.nodes))
	for i, n := range c.nodes {
		out[i] = n.term
	}
	return out
}

func (n *rtNode) sampleTimeout() time.Duration {
	span := int64(n.cfg.ElectionMax-n.cfg.ElectionMin) + 1
	return time.Duration(int64(n.cfg.ElectionMin)+n.rng.Int63n(span)) * time.Millisecond
}

// run 是节点唯一的状态机驱动 goroutine。所有节点状态变更都在
// Cluster.mu 下进行；锁内只做非阻塞 channel 入队，不会阻塞。
func (n *rtNode) run(c *Cluster) {
	defer c.wg.Done()
	n.timer = time.NewTimer(n.sampleTimeout())
	for {
		select {
		case <-c.stop:
			n.timer.Stop()
			return
		case <-n.timer.C:
			c.mu.Lock()
			n.onTimeout()
			c.mu.Unlock()
		case m := <-n.events:
			c.mu.Lock()
			n.onMessage(m)
			c.mu.Unlock()
		}
	}
}

func (n *rtNode) armElection() { n.timer.Reset(n.sampleTimeout()) }

func (n *rtNode) armHeartbeat() {
	n.timer.Reset(time.Duration(n.cfg.Heartbeat) * time.Millisecond)
}

func (n *rtNode) onTimeout() {
	switch n.role {
	case Leader:
		n.broadcast(rtMsg{kind: evAppend, from: n.id, term: n.term})
		n.armHeartbeat()
	case PreCandidate:
		// PreVote 试探未获多数派：退回跟随者、重新挂定时器，
		// 不计选举失败；在途授权仍可重新激活本轮。
		n.preGrants = nil
		n.role = Follower
		n.armElection()
	case Candidate:
		// 正式投票超时：一次真正的选举失败。
		n.failCampaign()
		n.startCampaign()
	default:
		n.startCampaign()
	}
}

// failCampaign 只能在节点 goroutine 内调用。
// 只有正式竞选（Candidate）失败才计数；PreVote 退避不计选举失败。
func (n *rtNode) failCampaign() {
	if n.preGrants == nil && n.grants == nil {
		return
	}
	if n.role == Candidate {
		n.failed++
	}
	n.preGrants = nil
	n.grants = nil
}

func (n *rtNode) startCampaign() {
	n.attempts++
	// 无论 PreVote 还是正式竞选，都重新挂选举超时，
	// 本轮失败时由定时器触发重试。
	n.armElection()
	if n.cfg.PreVote && n.role == Follower {
		// PreVote：不递增自身任期，先用 term+1 试探多数派。
		n.role = PreCandidate
		n.preGrants = map[int]bool{n.id: true}
		n.broadcast(rtMsg{kind: evVoteReq, from: n.id, term: n.term + 1, pre: true})
		// 单节点集群：自投票即多数派，立即转正并当选。
		if len(n.preGrants) >= Quorum(n.cfg.Nodes) {
			n.role = Candidate
			n.term++
			n.votedFor = n.id
			n.preVotedFor = -1
			n.grants = map[int]bool{n.id: true}
			n.preGrants = nil
			if len(n.grants) >= Quorum(n.cfg.Nodes) {
				n.becomeLeader()
			}
		}
		return
	}
	n.role = Candidate
	n.term++
	n.votedFor = n.id
	n.grants = map[int]bool{n.id: true}
	// 正式竞选独立挂一个选举超时，超时即计失败并重试。
	n.armElection()
	n.broadcast(rtMsg{kind: evVoteReq, from: n.id, term: n.term})
}

func (n *rtNode) broadcast(m rtMsg) {
	for i := 0; i < n.cfg.Nodes; i++ {
		if i != n.id {
			n.net.send(i, m)
		}
	}
}

func (n *rtNode) onMessage(m rtMsg) {
	switch m.kind {
	case evVoteReq:
		n.onVoteReq(m)
	case evVoteResp:
		n.onVoteResp(m)
	case evAppend:
		n.onAppend(m)
	}
}

func (n *rtNode) onVoteReq(m rtMsg) {
	if m.term < n.term {
		n.net.send(m.from, rtMsg{kind: evVoteResp, from: n.id, term: n.term, pre: m.pre})
		return
	}
	if m.pre {
		// 在位领导者不参与预投票。
		if n.role == Leader {
			n.net.send(m.from, rtMsg{kind: evVoteResp, from: n.id, term: n.term, pre: true})
			return
		}
		// 同任期的其他预候选者拒绝让位，靠各自随机超时重试。
		if n.role == PreCandidate {
			n.net.send(m.from, rtMsg{kind: evVoteResp, from: n.id, term: n.term, pre: true})
			return
		}
		// PreVote 授权排他：同一预期任期内只预投一个候选者，
		// 杜绝同任期选票瓜分。
		if n.preVotedFor != -1 && n.preVotedFor != m.from {
			n.net.send(m.from, rtMsg{kind: evVoteResp, from: n.id, term: n.term, pre: true})
			return
		}
		n.preVotedFor = m.from
		n.net.send(m.from, rtMsg{kind: evVoteResp, from: n.id, term: n.term, pre: true, grant: true})
		n.armElection()
		return
	}
	if m.term > n.term {
		n.failCampaign()
		n.term = m.term
		n.votedFor = -1
		n.preVotedFor = -1
		n.role = Follower
	}
	if m.term == n.term && (n.votedFor == -1 || n.votedFor == m.from) {
		n.votedFor = m.from
		n.role = Follower
		n.net.send(m.from, rtMsg{kind: evVoteResp, from: n.id, term: n.term, grant: true})
		n.armElection()
		return
	}
	n.net.send(m.from, rtMsg{kind: evVoteResp, from: n.id, term: n.term})
}

func (n *rtNode) onVoteResp(m rtMsg) {
	q := Quorum(n.cfg.Nodes)
	if m.pre {
		// 候选者可能在响应在途期间超时退避为跟随者；迟到但仍
		// 针对同一预期任期（投票者任期不低于候选者当前任期）的
		// 授权依然有效，重新激活本轮 PreVote。
		if n.role == Follower && m.term >= n.term && m.grant {
			n.role = PreCandidate
			n.preGrants = map[int]bool{n.id: true}
		}
		if n.role != PreCandidate {
			return
		}
		if !m.grant {
			if m.term > n.term {
				n.stepDown(m.term)
			}
			return
		}
		n.preGrants[m.from] = true
		if len(n.preGrants) < q {
			return
		}
		// 预投票通过：转正，递增任期发起正式投票。
		n.role = Candidate
		n.term++
		n.votedFor = n.id
		n.preVotedFor = -1
		n.grants = map[int]bool{n.id: true}
		n.preGrants = nil
		// 正式竞选独立挂一个选举超时，超时即计失败并重试。
		n.armElection()
		n.broadcast(rtMsg{kind: evVoteReq, from: n.id, term: n.term})
		return
	}
	if n.role != Candidate {
		return
	}
	if !m.grant {
		if m.term > n.term {
			n.stepDown(m.term)
		}
		return
	}
	if m.term != n.term {
		return
	}
	if n.grants == nil {
		n.grants = map[int]bool{}
	}
	if !n.grants[m.from] {
		n.grants[m.from] = true
		// 每收到一张新授权就刷新竞选定时器，避免授权在途时误超时。
		n.armElection()
	}
	if len(n.grants) < q {
		return
	}
	n.becomeLeader()
}

// becomeLeader 集中当选动作，单节点快速路径与正式竞选共用。
func (n *rtNode) becomeLeader() {
	n.role = Leader
	n.grants = nil
	n.broadcast(rtMsg{kind: evAppend, from: n.id, term: n.term})
	n.armHeartbeat()
}

func (n *rtNode) stepDown(term int) {
	if term <= n.term {
		return
	}
	n.failCampaign()
	n.term = term
	n.votedFor = -1
	n.preVotedFor = -1
	n.role = Follower
	n.armElection()
}

func (n *rtNode) onAppend(m rtMsg) {
	if m.term < n.term {
		return
	}
	n.failCampaign()
	if m.term > n.term {
		n.term = m.term
		n.votedFor = -1
		n.preVotedFor = -1
	}
	n.role = Follower
	n.armElection()
}
