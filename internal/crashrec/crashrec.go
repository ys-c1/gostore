// Package crashrec 做崩溃恢复与日志截断判定。
package crashrec

// Entry 是日志条目，Committed 表示已提交。
type Entry struct {
	Index     int
	Committed bool
}

// Keep 返回可安全保留的最后索引：最后一个已提交条目。
func Keep(es []Entry) int {
	last := -1
	for _, e := range es {
		if e.Committed && e.Index > last {
			last = e.Index
		}
	}
	return last
}

// TruncateTail 返回需要丢弃的未提交条目数。
func TruncateTail(es []Entry) int {
	keep := Keep(es)
	n := 0
	for _, e := range es {
		if e.Index > keep {
			n++
		}
	}
	return n
}

// Recover 是内存日志的恢复判定：返回可安全保留的最后索引与需丢弃的条目数，
// 分别等价于 Keep 与 TruncateTail。磁盘 WAL 的实际截断见 wal.go 的 RecoverDir。
func Recover(es []Entry) (lastCommitted int, dropped int) {
	return Keep(es), TruncateTail(es)
}
