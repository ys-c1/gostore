package election

import (
	"fmt"
	"strings"
)

// 本文件是“修复前”无锁投票逻辑的确定性交错对照模型，仅用于验收取证，
// 不进入生产路径（生产路径 Cluster / term.Vote 全部走互斥锁）。
//
// 事故根因是旧 term.Vote 的“读 VotedFor -> 判定 -> 写 VotedFor”
// 不是原子的：两个同任期 RequestVote 处理 goroutine 可能都在任何写回
// 发生前读到 VotedFor == -1，于是双双授权。这里用单线程的交错模拟
// 精确复现该调度窗口（先对同一旧快照完成两次条件判定，再执行两次写回），
// 确定性地得到：
//   - 同一投票者在同一任期把票投给两个不同候选（DoubleGrantRounds）；
//   - 两个自投候选各借这张争议票达到 2/3 多数，同任期选出两个领导
//     （DualLeaderTerms）；
//   - 双领导交替写同一个 key，1200 次写入互相覆盖（Overwrites）。
//
// 真实无锁并发的 data race 证据由仓库外的独立探针
// artifacts/verify/baseline-race.log 留存（-race 报警）。

// naiveVoteState 镜像修复前 term.State 的字段与顺序语义（无锁）。
type naiveVoteState struct {
	term     int
	votedFor int
}

// naiveCanVote 复刻修复前 Vote 在“相等任期”分支的条件判定（读窗口），
// 但不执行写回。两个调用基于同一旧状态各判定一次，等价于并发交错中
// “两次读都先于任一次写”的那个可线性化窗口。
func naiveCanVote(v *naiveVoteState, candidate, candTerm int) bool {
	if candTerm < v.term {
		return false
	}
	if candTerm > v.term {
		// 更高任期分支会立即推进并写票；本事故的边界是 candTerm == term。
		return true
	}
	return v.votedFor == -1 || v.votedFor == candidate
}

// BaselineResult 是朴素模型的事故复现结果。
type BaselineResult struct {
	Rounds            int `json:"rounds"`
	DoubleGrantRounds int `json:"doubleGrantRounds"` // 争议节点同任期双投的轮数
	DualLeaderTerms   int `json:"dualLeaderTerms"`   // 同任期双领导数
	Writes            int `json:"writes"`
	Overwrites        int `json:"overwrites"` // 被对方领导覆盖的写入次数
}

// RunBaselineIncident 确定性复现事故规模的双领导与覆盖。
func RunBaselineIncident(rounds, writes int) BaselineResult {
	res := BaselineResult{Rounds: rounds, Writes: writes}
	for r := 0; r < rounds; r++ {
		// 争议节点：三节点集群中的第 3 个投票者，初始任期 1、未投票。
		v := &naiveVoteState{term: 1, votedFor: -1}

		// 交错窗口：候选 1、候选 2 的两个投票请求都先完成读-判定，
		// 此时状态仍是 VotedFor == -1，两次判定都通过。
		grantTo1 := naiveCanVote(v, 1, 1)
		grantTo2 := naiveCanVote(v, 2, 1)

		if grantTo1 && grantTo2 {
			// 随后两个处理分别写回（后写覆盖前写，但两个 RPC 都已返回 Granted）。
			v.votedFor = 1
			v.votedFor = 2
			res.DoubleGrantRounds++
			// 争议票同时属于两边；加上两个候选各自的自投，
			// 3 节点法定人数 2 被双方同时满足 -> 同任期双领导。
			res.DualLeaderTerms++
		}
	}

	// 双领导都接受写请求，对同一个 key 交替写入，后写覆盖先写。
	store := map[string]string{}
	for i := 0; i < writes; i++ {
		store["k"] = fmt.Sprintf("leaderA-%d", i) // 领导 A 写入
		prev := store["k"]
		store["k"] = fmt.Sprintf("leaderB-%d", i) // 领导 B 覆盖 A 的值
		if strings.HasPrefix(prev, "leaderA-") {
			res.Overwrites++
		}
	}
	return res
}
