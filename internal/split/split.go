// Package split 做分片分裂判定。
package split

// Shard 是一个分片。
type Shard struct {
	ID    int
	Keys  int
	Limit int
}

// ShouldSplit 判断是否该分裂。
func ShouldSplit(s Shard) bool {
	if s.Limit <= 0 {
		return false
	}
	return s.Keys > s.Limit
}

// SplitPoint 返回分裂后的两片大小。
func SplitPoint(s Shard) (int, int) {
	return s.Keys / 2, s.Keys - s.Keys/2
}
