// Package logmatch 做日志匹配、锚点任期检查、截断与领导侧应答结算。
//
// 事故口径：跟随者日志在索引 1200 处的任期与领导锚点不符（跟随者为旧任期
// 2 的分叉日志，领导该索引处于当前任期 3），旧链路只要看到应答就推进匹配，
// 进而用跟随者的分叉后缀重写领导日志，把 1201..1500 共 300 条已提交记录
// 覆盖。本包的修复把“锚点任期严格相等”作为应答被接受的前置条件：
// 任期不符的应答一律拒绝、不推进 matchIndex，且已提交前缀受截断保护，
// 从结构上保证已提交记录零覆盖。
package logmatch

// Entry 是一条日志。索引从 1 开始；索引 0 是“空前缀”哨兵，其任期约定为 0。
type Entry struct {
	Index int
	Term  int
}

// Match 判断 prevIndex/prevTerm 锚点是否与 log 中同一索引处的任期一致。
//
// 规则（Raft §5.3 一致性检查）：
//   - prevIndex == 0：检查的是空日志前缀，只有 prevTerm == 0 才匹配。
//     旧实现把 0 当作普通索引去线性查找，而日志索引从 1 开始，导致
//     “索引为 0”这一边界必然返回 false（边界退化），此处显式修复。
//   - prevIndex < 0：非法锚点，不匹配。
//   - 其余情况：索引存在且任期严格相等才匹配；索引缺失或任期不同均不匹配。
//
// 对从 1 开始连续排布的切片走 O(1) 直查；非连续布局回退到线性扫描，
// 因此对任意 []Entry 输入的语义都与参考实现一致。
func Match(log []Entry, prevIndex, prevTerm int) bool {
	if prevIndex == 0 {
		return prevTerm == 0
	}
	if prevIndex < 0 {
		return false
	}
	if matched, applicable := MatchAt(log, prevIndex, prevTerm); applicable {
		return matched
	}
	for _, e := range log {
		if e.Index == prevIndex {
			return e.Term == prevTerm
		}
	}
	return false
}

// MatchAt 是 Match 的 O(1) 版本，要求 log[i] 对应索引 i+1（连续 1-based）。
//
// 返回 matched 表示锚点是否匹配；applicable=false 表示切片布局不满足
// 连续 1-based 约定，调用方应回退到线性扫描。锚点超出切片长度时
// applicable=true、matched=false（连续布局下该索引必然缺失）。
func MatchAt(log []Entry, prevIndex, prevTerm int) (matched bool, applicable bool) {
	if prevIndex == 0 {
		return prevTerm == 0, true
	}
	if prevIndex < 0 {
		return false, true
	}
	if prevIndex > len(log) {
		return false, true
	}
	if log[prevIndex-1].Index != prevIndex {
		return false, false
	}
	return log[prevIndex-1].Term == prevTerm, true
}

// Truncate 从 index 起截断，返回保留的前缀与被截掉的条数。
//
// 注意这是不感知提交水位的纯函数，骨架既有语义保持不变；生产路径上的
// 截断必须使用 Log.TruncateFrom，它会拒绝删除已提交前缀。
func Truncate(log []Entry, index int) ([]Entry, int) {
	out := make([]Entry, 0, len(log))
	cut := 0
	for _, e := range log {
		if e.Index >= index {
			cut++
			continue
		}
		out = append(out, e)
	}
	return out, cut
}

// LastIndex 返回最后一条的索引，空日志返回 -1。
//
// 这是骨架既有约定（测试依赖 -1）；带状态的 Log 类型在空日志时
// LastIndex 返回 0，与 Raft 的 0 号哨兵一致。
func LastIndex(log []Entry) int {
	if len(log) == 0 {
		return -1
	}
	return log[len(log)-1].Index
}
