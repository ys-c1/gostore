// Package commit 计算提交索引。
package commit

// Entry 是一条日志。
type Entry struct {
	Index  int
	Term   int
	OnDisk bool
}

// MatchIndex 返回多数派已落盘的最大索引。
func MatchIndex(entries []Entry, majority int) int {
	best := -1
	for _, e := range entries {
		if e.OnDisk && e.Index > best {
			best = e.Index
		}
	}
	if len(entries) < majority {
		return -1
	}
	return best
}

// CanCommit 判断当前任期条目是否可在多数派上提交。
func CanCommit(replicated, majority int, termMatches bool) bool {
	if majority <= 0 || !termMatches {
		return false
	}
	return replicated >= majority
}
