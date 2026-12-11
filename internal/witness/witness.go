// Package witness 处理集群投票与法定人数判定。
//
// 计票口径只有一条：法定人数只按“存数据的成员”（数据副本）计算。
// 只旁听、不存数据的节点（observer / listener，或旧结构里 Witness 标记的
// 节点）可以接收复制流、可以投赞成票，但它不是投票成员：
//
//   - 不计入多数派分母（dataMembers，而不是 len(votes) 或集群总节点数）；
//   - 它的赞成票不计入 DataYes。
//
// 事故形状：2 个数据副本 + 1 个旁听节点。旧实现把旁听票计入总票数、
// 用 3 个总节点算多数派（Quorum(3)=2），于是“领导数据副本赞成 +
// 旁听节点赞成”被当成多数派，实际只有领导这 1 份数据落盘；领导所在
// 节点断电且磁盘损毁后，300 条写入全部丢失。修正后分母是 2 个数据
// 成员、门槛 Quorum(2)=2，只有 1 张数据赞成票时判定不通过，写入不得
// 向客户端确认。
package witness

import "sync"

// Role 表示成员在集群中的数据职责。
type Role uint8

const (
	// RoleData 是存数据的投票成员（数据副本），参与法定人数。
	RoleData Role = iota
	// RoleObserver 是只旁听、不存数据的节点，不参与计票与多数派分母。
	RoleObserver
)

// Vote 是一次投票。
type Vote struct {
	// Node 是投票节点 ID。
	Node int
	// Granted 表示该节点是否赞成。
	Granted bool
	// Witness 为兼容旧骨架保留：true 表示这张票来自只旁听、不存数据的
	// 节点。新代码请优先使用 Role；两个标记任一表明旁听，就按旁听处理。
	Witness bool
	// Role 是投票节点的角色。零值 RoleData 与旧调用方式兼容。
	Role Role
}

// IsObserver 报告这张票是否来自不存数据的旁听节点。
func (v Vote) IsObserver() bool { return v.Witness || v.Role == RoleObserver }

// Member 是拓扑中的一个成员。
type Member struct {
	ID   int
	Role Role
}

// IsDataMember 报告该成员是否是存数据的投票成员。
func (m Member) IsDataMember() bool { return m.Role != RoleObserver }

// DataMemberCount 返回拓扑中存数据的成员数量（多数派分母）。
func DataMemberCount(members []Member) int {
	n := 0
	for _, m := range members {
		if m.Role != RoleObserver {
			n++
		}
	}
	return n
}

// Quorum 返回 n 个存数据成员达成多数派所需的赞成票数：n/2+1。
// n<=0 时返回 0（没有数据成员就不存在法定人数）。
func Quorum(dataMembers int) int {
	if dataMembers <= 0 {
		return 0
	}
	return dataMembers/2 + 1
}

// Tally 是一次计票的结果。字段全部是值类型，Count 不产生堆分配。
type Tally struct {
	// DataMembers 参与法定人数的存数据成员数（分母）。
	DataMembers int
	// Need 多数派门槛，等于 Quorum(DataMembers)。
	Need int
	// DataYes 存数据成员中的赞成票数（唯一参与判定的票数）。
	DataYes int
	// DataVotesSeen 票单中来自数据成员的票数（含反对票）。
	DataVotesSeen int
	// ObserverVotes 被排除的旁听票数（含赞成与反对）。
	ObserverVotes int
	// ObserverYes 旁听票中的赞成数，仅用于观测与证据，不参与判定。
	ObserverYes int
	// Pass 表示 DataYes >= Need（且至少有一个数据成员）。
	Pass bool
}

// Count 对票单做单遍计票。votes 可以混入旁听节点的票，但判定只统计
// 数据成员的赞成票；dataMembers 必须由调用方从成员拓扑给出，不能用
// len(votes) 代替——票单长度取决于收到了多少张票，且可能包含旁听票。
func Count(votes []Vote, dataMembers int) Tally {
	t := Tally{DataMembers: dataMembers, Need: Quorum(dataMembers)}
	for _, v := range votes {
		if v.IsObserver() {
			t.ObserverVotes++
			if v.Granted {
				t.ObserverYes++
			}
			continue
		}
		t.DataVotesSeen++
		if v.Granted {
			t.DataYes++
		}
	}
	t.Pass = dataMembers > 0 && t.DataYes >= t.Need
	return t
}

// TallyVotes 是 Count 的语义化别名，供验收驱动与外部调用使用。
func TallyVotes(votes []Vote, dataMembers int) Tally { return Count(votes, dataMembers) }

// Enough 判断数据成员的赞成票是否达到多数派。
// 旁听票一律不计；dataMembers 是存数据的成员数，不是集群总节点数。
// 签名与旧骨架保持一致，语义已修正为“只按存数据的成员算”。
func Enough(votes []Vote, dataMembers int) bool {
	return Count(votes, dataMembers).Pass
}

// LegacyEnough 是修复前的错误计票口径，仅用于事故复现与验收对照：
// 把所有 Granted 票（包括旁听票）都计入，并用集群总节点数（含旁听）
// 计算多数派门槛。生产路径不得调用；验收驱动用它证明同一时间线在
// 旧规则下确实会把“1 份数据 + 1 张旁听票”误判为多数派并丢数据。
func LegacyEnough(votes []Vote, totalNodes int) bool {
	granted := 0
	for _, v := range votes {
		if v.Granted {
			granted++
		}
	}
	return granted >= Quorum(totalNodes)
}

// Collector 是并发安全的计票收集器。多个 goroutine 可以并发 Add 投票，
// Add 的返回值与 Snapshot 都是锁内算出的一致快照，因此并发计票时
// 每个观测者看到的票数都与线性化顺序下的结果一致。
type Collector struct {
	mu          sync.Mutex
	dataMembers int
	votes       []Vote
}

// NewCollector 创建一个以 dataMembers 个数据成员为分母的收集器。
func NewCollector(dataMembers int) *Collector {
	return &Collector{dataMembers: dataMembers}
}

// Add 提交一张票，返回提交后这份票单的一致计票结果。
func (c *Collector) Add(v Vote) Tally {
	c.mu.Lock()
	c.votes = append(c.votes, v)
	t := Count(c.votes, c.dataMembers)
	c.mu.Unlock()
	return t
}

// Snapshot 返回当前全部已收票的一致计票结果。
func (c *Collector) Snapshot() Tally {
	c.mu.Lock()
	defer c.mu.Unlock()
	return Count(c.votes, c.dataMembers)
}

// Votes 返回已收集票单的副本（测试与核对使用）。
func (c *Collector) Votes() []Vote {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]Vote, len(c.votes))
	copy(out, c.votes)
	return out
}

// Len 返回已收集票数。
func (c *Collector) Len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.votes)
}
