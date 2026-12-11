// Package merge 做分片合并判定。
package merge

// Shard 是一个分片。
type Shard struct {
	ID   int
	Keys int
}

// ShouldMerge 判断两片是否应合并：合计不超过单片上限。
func ShouldMerge(a, b Shard, limit int) bool {
	if limit <= 0 {
		return false
	}
	if a.ID == b.ID {
		return false
	}
	return a.Keys+b.Keys <= limit
}

// Result 返回合并后的键数。
func Result(a, b Shard) int { return a.Keys + b.Keys }
