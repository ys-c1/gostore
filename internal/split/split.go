// Package split 做分片分裂判定与在线分裂管理。
package split

// Shard 是一个分片的判定视图（纯函数输入）。
type Shard struct {
	ID    int
	Keys  int
	Limit int
}

// ShouldSplit 判断是否该分裂。
//
// 阈值语义是“达到上限即分裂”：Keys == Limit 这一边界即触发（含等号），
// 而不是“超过上限一个 Limit（即 Keys 达到 2*Limit）才分裂”。
// Limit 非正数属于非法配置，一律不分裂。
func ShouldSplit(s Shard) bool {
	if s.Limit <= 0 {
		return false
	}
	return s.Keys >= s.Limit
}

// SplitPoint 返回分裂后的两片大小：左片取 Keys/2，右片取剩余（上中位分割）。
// 例如 Keys=200 时返回 (100, 100)；Keys=7 时返回 (3, 4)。
func SplitPoint(s Shard) (int, int) {
	return s.Keys / 2, s.Keys - s.Keys/2
}
