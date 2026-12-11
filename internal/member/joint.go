// 成员变更的联合共识（joint consensus）计票核心与并发安全状态机。
//
// 事故根因：3 节点旧集合 O={1,2,3} 扩到 5 节点新集合 N={1,2,3,4,5} 时，
// 旧实现只按新集合算多数派（Quorum(5)=3）。票集 {1,4,5}（协调节点 1 加
// 两个新节点）恰好满足新集合多数派，于是在旧集合只有 1/3 确认（节点 2、3
// 未确认）时就切流，最终 300 条写入丢失。
//
// 正确口径是 Raft 联合共识两阶段的第一道硬门：联合配置 C_{O,N} 必须同时
// 拿到旧集合多数派 Quorum(|O|)=2 与新集合多数派 Quorum(|N|)=3，
// 即 JointTally.JointMet 为 true，才允许把流量切到新集合。
// 交集成员（扩容时保留下来的旧节点）的同一张票在两套统计中各计一次。
package member

import (
	"errors"
	"fmt"
	"sync"
	"time"
)

var (
	// ErrInvalidSet 表示成员集合非法（空集合或非正节点 ID）。
	ErrInvalidSet = errors.New("member: 成员集合非法：新旧集合均不能为空，节点 ID 必须为正且集合内不重复")
	// ErrChangeActive 表示同一 Manager 上已有未完成的变更（配置变更必须串行）。
	ErrChangeActive = errors.New("member: 已有进行中的成员变更")
	// ErrChangeNotActive 表示提交的 Change 不是 Manager 当前活动变更。
	ErrChangeNotActive = errors.New("member: 该变更不是当前活动变更")
	// ErrWrongStage 表示变更阶段尚未到达可提交的状态。
	ErrWrongStage = errors.New("member: 变更阶段不满足提交条件")
)

// Stage 是一次成员变更的状态机阶段。
type Stage int

const (
	// StageJointVoting 联合配置 C_{Old,New} 投票中。
	StageJointVoting Stage = iota
	// StageJointCommitted 新旧两套多数派都已满足，联合配置提交，允许切流。
	StageJointCommitted
	// StageNewVoting 新配置 C_New 投票中（联合配置已生效）。
	StageNewVoting
	// StageComplete 新配置已提交，变更完成，Manager 安装 New 为当前配置。
	StageComplete
)

// String 返回阶段的中文名，用于日志与验收报告。
func (s Stage) String() string {
	switch s {
	case StageJointVoting:
		return "joint-voting"
	case StageJointCommitted:
		return "joint-committed(allow-cutover)"
	case StageNewVoting:
		return "new-voting"
	case StageComplete:
		return "complete"
	default:
		return fmt.Sprintf("Stage(%d)", int(s))
	}
}

// QuorumTally 是单个成员集合的计票结果。
type QuorumTally struct {
	// Size 集合成员数（多数派分母）。
	Size int `json:"size"`
	// Need 多数派门槛 Quorum(Size)。
	Need int `json:"need"`
	// Yes 集合成员中投赞成的不同节点数。
	Yes int `json:"yes"`
	// Seen 票单中出现过的集合成员数（含反对票）。
	Seen int `json:"seen"`
	// Met 赞成票是否达到多数派。
	Met bool `json:"met"`
}

// JointTally 是联合共识计票结果：Old 与 New 两套多数派必须同时满足。
type JointTally struct {
	Old      QuorumTally `json:"old"`
	New      QuorumTally `json:"new"`
	JointMet bool        `json:"jointMet"`
}

// ValidateSet 校验成员集合：两套集合非空、节点 ID 为正、集合内无重复。
// 注意它不要求 Old 与 New 有交集——等基数替换（O 与 N 完全不相交）是
// 合法的边界场景，由联合闸门分别要求两套多数派来保证安全。
func ValidateSet(s Set) error {
	if len(s.Old) == 0 || len(s.New) == 0 {
		return ErrInvalidSet
	}
	if dup := duplicateID(s.Old); dup != 0 {
		return fmt.Errorf("%w: Old 中节点 %d 重复", ErrInvalidSet, dup)
	}
	if dup := duplicateID(s.New); dup != 0 {
		return fmt.Errorf("%w: New 中节点 %d 重复", ErrInvalidSet, dup)
	}
	for _, id := range s.Old {
		if id <= 0 {
			return fmt.Errorf("%w: Old 含非法节点 ID %d", ErrInvalidSet, id)
		}
	}
	for _, id := range s.New {
		if id <= 0 {
			return fmt.Errorf("%w: New 含非法节点 ID %d", ErrInvalidSet, id)
		}
	}
	return nil
}

func duplicateID(ids []int) int {
	seen := make(map[int]struct{}, len(ids))
	for _, id := range ids {
		if _, ok := seen[id]; ok {
			return id
		}
		seen[id] = struct{}{}
	}
	return 0
}

// CountJoint 是联合计票的确定性纯函数：票单为“节点 ID -> 是否赞成”。
// 每个节点在每个集合内至多计一次；交集节点的票在 Old、New 两套统计中
// 各计一次。返回的 JointMet 当且仅当两套多数派都满足。
func CountJoint(s Set, votes map[int]bool) JointTally {
	jt := JointTally{
		Old: countSetQuorum(s.Old, votes),
		New: countSetQuorum(s.New, votes),
	}
	jt.JointMet = jt.Old.Met && jt.New.Met
	return jt
}

func countSetQuorum(members []int, votes map[int]bool) QuorumTally {
	q := Quorum(len(members))
	t := QuorumTally{Size: len(members), Need: q}
	seen := make(map[int]struct{}, len(members))
	for _, id := range members {
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		if granted, ok := votes[id]; ok {
			t.Seen++
			if granted {
				t.Yes++
			}
		}
	}
	t.Met = len(members) > 0 && t.Yes >= q
	return t
}

// JointBallot 是联合配置投票的并发安全收集器。多个 goroutine 可以并发
// Vote / Tally；所有快照都在同一把锁内由完整票单算出，不存在撕裂读，
// 也不会因重复投票而重复计票。
type JointBallot struct {
	mu    sync.Mutex
	set   Set
	votes map[int]bool
}

// NewJointBallot 以给定新旧集合创建联合投票器。
func NewJointBallot(s Set) (*JointBallot, error) {
	if err := ValidateSet(s); err != nil {
		return nil, err
	}
	return &JointBallot{set: cloneSet(s), votes: make(map[int]bool)}, nil
}

// Vote 记录一张票；同一节点重复投票以最后一次为准（幂等），返回提交后
// 这份票单的一致联合计票结果。
func (b *JointBallot) Vote(node int, granted bool) JointTally {
	b.mu.Lock()
	b.votes[node] = granted
	t := CountJoint(b.set, b.votes)
	b.mu.Unlock()
	return t
}

// Tally 返回当前票单的一致快照。
func (b *JointBallot) Tally() JointTally {
	b.mu.Lock()
	defer b.mu.Unlock()
	return CountJoint(b.set, b.votes)
}

// Votes 返回票单副本，供串行复核与证据输出。
func (b *JointBallot) Votes() map[int]bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := make(map[int]bool, len(b.votes))
	for k, v := range b.votes {
		out[k] = v
	}
	return out
}

// Set 返回投票器绑定的集合副本。
func (b *JointBallot) Set() Set {
	b.mu.Lock()
	defer b.mu.Unlock()
	return cloneSet(b.set)
}

// QuorumBallot 是单集合（C_New 阶段）的并发安全计票器。
type QuorumBallot struct {
	mu      sync.Mutex
	members []int
	votes   map[int]bool
}

// NewQuorumBallot 创建单集合投票器。
func NewQuorumBallot(members []int) (*QuorumBallot, error) {
	if len(members) == 0 {
		return nil, ErrInvalidSet
	}
	if dup := duplicateID(members); dup != 0 {
		return nil, fmt.Errorf("%w: 成员 %d 重复", ErrInvalidSet, dup)
	}
	for _, id := range members {
		if id <= 0 {
			return nil, fmt.Errorf("%w: 含非法节点 ID %d", ErrInvalidSet, id)
		}
	}
	return &QuorumBallot{members: append([]int(nil), members...), votes: make(map[int]bool)}, nil
}

// Vote 记录一张票并返回最新一致计票。
func (b *QuorumBallot) Vote(node int, granted bool) QuorumTally {
	b.mu.Lock()
	b.votes[node] = granted
	t := countSetQuorum(b.members, b.votes)
	b.mu.Unlock()
	return t
}

// Tally 返回一致快照。
func (b *QuorumBallot) Tally() QuorumTally {
	b.mu.Lock()
	defer b.mu.Unlock()
	return countSetQuorum(b.members, b.votes)
}

// Change 是一次成员变更的状态机实例。每个 Change 独立持有两轮投票；
// 它本身的阶段字段由内部锁保护，可被并发观测。
type Change struct {
	id          uint64
	from        []int
	to          Set
	joint       *JointBallot
	newBallot   *QuorumBallot
	mu          sync.Mutex
	stage       Stage
	startedAt   time.Time
	cutAt       time.Time
	completedAt time.Time
}

// NewChange 创建一个尚未开始投票的变更（供 Manager 与并发变更注册表共用）。
// from 是当前生效成员，to 是目标联合集合（to.Old 通常等于 from）。
func NewChange(id uint64, from []int, to Set) (*Change, error) {
	if len(from) == 0 {
		return nil, fmt.Errorf("%w: 当前成员为空", ErrInvalidSet)
	}
	if err := ValidateSet(to); err != nil {
		return nil, err
	}
	jb, err := NewJointBallot(to)
	if err != nil {
		return nil, err
	}
	nb, err := NewQuorumBallot(to.New)
	if err != nil {
		return nil, err
	}
	return &Change{
		id:        id,
		from:      append([]int(nil), from...),
		to:        cloneSet(to),
		joint:     jb,
		newBallot: nb,
		stage:     StageJointVoting,
		startedAt: time.Now(),
	}, nil
}

// ID 返回变更单调编号。
func (c *Change) ID() uint64 { return c.id }

// From 返回变更前生效成员副本。
func (c *Change) From() []int { return append([]int(nil), c.from...) }

// To 返回目标集合副本。
func (c *Change) To() Set { return cloneSet(c.to) }

// Stage 返回当前阶段快照。
func (c *Change) Stage() Stage {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.stage
}

// StartedAt 返回变更创建时间。
func (c *Change) StartedAt() time.Time { return c.startedAt }

// CutAt 返回联合配置提交（允许切流）的时间，未到达为零值。
func (c *Change) CutAt() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.cutAt
}

// CompletedAt 返回变更完成时间，未完成返回零值。
func (c *Change) CompletedAt() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.completedAt
}

// AckJoint 记录 C_{Old,New} 联合配置的一张应答票。
func (c *Change) AckJoint(node int, granted bool) JointTally {
	return c.joint.Vote(node, granted)
}

// JointTally 返回联合投票的一致快照。
func (c *Change) JointTally() JointTally { return c.joint.Tally() }

// AckNew 记录 C_New 新配置的一张应答票（联合提交后进入该阶段）。
func (c *Change) AckNew(node int, granted bool) QuorumTally {
	return c.newBallot.Vote(node, granted)
}

// NewTally 返回新配置投票的一致快照。
func (c *Change) NewTally() QuorumTally { return c.newBallot.Tally() }

// CutAllowed 是修复后的切流硬闸门：只有联合配置两套多数派都满足、
// 阶段推进到 StageJointCommitted 后才允许把流量切到新集合。
// 事故版本等价于只检查 NewTally().Met（见 legacy.go）。
func (c *Change) CutAllowed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.stage >= StageJointCommitted
}

// CommitJoint 在两套多数派同时满足时提交联合配置并开放切流；
// 条件不满足或阶段已推进时返回 (false, 当前计票)，状态不变。
func (c *Change) CommitJoint() (bool, JointTally) {
	t := c.joint.Tally()
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.stage != StageJointVoting || !t.JointMet {
		return false, t
	}
	c.stage = StageJointCommitted
	c.cutAt = time.Now()
	return true, t
}

// CommitNew 在联合配置已提交且新集合多数派满足时提交 C_New，
// 把变更推进到 StageComplete。
func (c *Change) CommitNew() (bool, QuorumTally) {
	t := c.newBallot.Tally()
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.stage != StageJointCommitted || !t.Met {
		return false, t
	}
	c.stage = StageComplete
	c.completedAt = time.Now()
	return true, t
}

// ChangeRecord 是一次已完成变更的不可变记录，供观测与对账。
type ChangeRecord struct {
	ID          uint64    `json:"id"`
	Revision    uint64    `json:"revision"`
	From        []int     `json:"from"`
	To          Set       `json:"to"`
	OldYes      int       `json:"oldYes"`
	OldNeed     int       `json:"oldNeed"`
	NewYes      int       `json:"newYes"`
	NewNeed     int       `json:"newNeed"`
	CompletedAt time.Time `json:"completedAt"`
}

// Manager 串行化成员变更并维护“当前生效成员”。真实共识里配置变更
// 由日志串行化，因此同一时刻只允许一个活动 Change；并发的 Begin
// 会得到 ErrChangeActive，由调用方重试或排队。
type Manager struct {
	mu      sync.Mutex
	active  []int
	rev     uint64
	nextID  uint64
	current *Change
	history []ChangeRecord
}

// NewManager 以 initial 为初始生效成员创建管理器。
func NewManager(initial []int) (*Manager, error) {
	if len(initial) == 0 {
		return nil, fmt.Errorf("%w: 初始成员为空", ErrInvalidSet)
	}
	if dup := duplicateID(initial); dup != 0 {
		return nil, fmt.Errorf("%w: 初始成员 %d 重复", ErrInvalidSet, dup)
	}
	for _, id := range initial {
		if id <= 0 {
			return nil, fmt.Errorf("%w: 初始成员含非法 ID %d", ErrInvalidSet, id)
		}
	}
	return &Manager{active: append([]int(nil), initial...)}, nil
}

// ActiveMembers 返回当前生效成员副本。
func (m *Manager) ActiveMembers() []int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]int(nil), m.active...)
}

// Revision 返回已完成变更的单调版本号。
func (m *Manager) Revision() uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.rev
}

// ActiveChange 返回当前活动变更（无则 nil）。
func (m *Manager) ActiveChange() *Change {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.current
}

// Begin 发起一次变更；若已有活动变更返回 ErrChangeActive。
func (m *Manager) Begin(to Set) (*Change, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.current != nil {
		return nil, ErrChangeActive
	}
	m.nextID++
	ch, err := NewChange(m.nextID, m.active, to)
	if err != nil {
		m.nextID--
		return nil, err
	}
	m.current = ch
	return ch, nil
}

// Complete 校验变更已到 StageComplete，安装 to.New 为当前成员，
// 推进版本并追加历史。
func (m *Manager) Complete(ch *Change) ([]int, uint64, ChangeRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.current != ch {
		return nil, m.rev, ChangeRecord{}, ErrChangeNotActive
	}
	ch.mu.Lock()
	stage := ch.stage
	completedAt := ch.completedAt
	ch.mu.Unlock()
	if stage != StageComplete {
		return nil, m.rev, ChangeRecord{}, fmt.Errorf("%w: 当前阶段=%s", ErrWrongStage, stage)
	}
	jt := ch.joint.Tally()
	m.active = append([]int(nil), ch.to.New...)
	m.rev++
	rec := ChangeRecord{
		ID:          ch.id,
		Revision:    m.rev,
		From:        append([]int(nil), ch.from...),
		To:          cloneSet(ch.to),
		OldYes:      jt.Old.Yes,
		OldNeed:     jt.Old.Need,
		NewYes:      jt.New.Yes,
		NewNeed:     jt.New.Need,
		CompletedAt: completedAt,
	}
	m.history = append(m.history, rec)
	m.current = nil
	return append([]int(nil), m.active...), m.rev, rec, nil
}

// History 返回已完成变更记录副本。
func (m *Manager) History() []ChangeRecord {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]ChangeRecord, len(m.history))
	copy(out, m.history)
	return out
}

func cloneSet(s Set) Set {
	return Set{Old: append([]int(nil), s.Old...), New: append([]int(nil), s.New...)}
}
