// Package logmatch 做日志匹配与索引检查。
package logmatch

// Entry 是一条日志。
type Entry struct {
	Index int
	Term  int
}

// Match 判断 prevIndex/prevTerm 是否匹配。
func Match(log []Entry, prevIndex, prevTerm int) bool {
	if prevIndex < 0 {
		return true
	}
	for _, e := range log {
		if e.Index == prevIndex {
			return e.Term == prevTerm
		}
	}
	return false
}

// Truncate 从 index 起截断，返回被截掉的条数。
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
func LastIndex(log []Entry) int {
	if len(log) == 0 {
		return -1
	}
	return log[len(log)-1].Index
}
