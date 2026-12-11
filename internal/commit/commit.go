// Package commit 计算“多数派已落盘”的提交索引。
//
// 事故根因：旧判定把“所有副本上报里出现过的最大落盘索引”直接当作提交索引，
// 再拿日志条目总数和门槛比较；于是五副本集群中只有两个副本 fsync 到 1200，
// 也会被判成已提交（等价于把多数派门槛错成 n/2=2，或让单个高水位副本决定
// 提交）。这两个副本随后同时故障，1200 条已确认记录在其余三个副本上没有任何
// 落盘副本，全部丢失。
//
// 正确规则（Raft 提交规则的落盘口径）：索引 i 可提交，当且仅当至少
// majority 个副本的“已 Sync 落盘连续水位”不小于 i。五副本的严格多数派是
// quorum.Quorum(5)=5/2+1=3，即恰好过半的边界是 3 票，不是 2 票。
// 判定只认 OnDisk（真正 fsync）的水位；只在内存应答、尚未落盘的写入不计票。
package commit

import "sort"

// Entry 是一个副本上报的落盘状态（也可表示领导日志中的一条条目）。
type Entry struct {
	// Index 是该副本已经落盘的最大连续索引，索引从 1 开始；0 表示尚无落盘前缀。
	Index int
	// Term 是 Index 对应条目的任期，用于 Raft 任期防护。
	Term int
	// OnDisk 为 true 表示该水位对应的日志已经 fsync 到磁盘；
	// false 只代表内存中的进度或未完成落盘，不能计入提交票数。
	OnDisk bool
}

// CanCommit 判断复制/确认票数达到 majority 且任期匹配时是否允许提交。
//
// majority<=0 或 termMatches=false 一律拒绝：前者是非法配置，后者对应
// Raft §5.4.2——当前任期条目才能被本任期直接提交，旧任期条目需等
// 当前任期条目提交后间接提交。
func CanCommit(replicated, majority int, termMatches bool) bool {
	if majority <= 0 || !termMatches {
		return false
	}
	return replicated >= majority
}

// MatchIndex 返回多数派真正落盘的最大索引；没有任何索引达到多数派时返回 -1。
//
// entries 的每个元素代表一个副本的落盘水位（Entry.Index=该副本已 fsync
// 的最大连续索引，Entry.OnDisk 表示落盘是否真实完成）。对每个候选索引统计
// “OnDisk 且 Index>=候选”的副本数，取满足 votes>=majority 的最大候选。
//
// 关键：不能直接返回 max(OnDisk.Index)——那只需要一个副本持有高索引，
// 正是“两副本落盘就提交”事故的判定错误。
func MatchIndex(entries []Entry, majority int) int {
	if majority <= 0 || len(entries) < majority {
		return -1
	}
	best := -1
	for _, cand := range entries {
		if !cand.OnDisk || cand.Index <= best {
			continue
		}
		votes := 0
		for _, e := range entries {
			if e.OnDisk && e.Index >= cand.Index {
				votes++
			}
		}
		if votes >= majority && cand.Index > best {
			best = cand.Index
		}
	}
	return best
}

// DurableCommitIndex 是 MatchIndex 的水位切片形式：durable[r] 是副本 r
// 已 fsync 的最大连续索引（0 表示该副本尚无落盘前缀）。
//
// 因为每个副本的水位是连续前缀，索引 i 达到多数派等价于“至少 majority 个
// 水位 >= i”。把水位升序排列后取倒数第 majority 个（即第 majority 大）
// 就是可提交的最大索引；该值为 0 表示没有任何索引达到门槛。
//
// 纯计算、不触碰 IO 与锁，五副本规模下单次判定为百纳秒级，远低于 5ms
// 的判定耗时门禁。函数不修改入参切片。
func DurableCommitIndex(durable []int, majority int) int {
	if majority <= 0 || len(durable) < majority {
		return 0
	}
	ordered := append(make([]int, 0, len(durable)), durable...)
	sort.Ints(ordered)
	return ordered[len(ordered)-majority]
}
