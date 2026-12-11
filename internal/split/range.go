package split

// Range 是半开的字典序键区间 [Start, End)。
// 空 Start 表示负无穷（最左片），空 End 表示正无穷（最右片）。
// 分裂时旧片保留左侧区间并沿用原分片 ID，新片接管右侧区间并获得新 ID。
type Range struct {
	Start string
	End   string
}

// Contains 判断 key 是否落在区间内。边界键归右片（End 为排他上界）。
func (r Range) Contains(key string) bool {
	if r.Start != "" && key < r.Start {
		return false
	}
	if r.End != "" && key >= r.End {
		return false
	}
	return true
}

// routeEntry 是不可变路由表中的一条“区间 -> 分片”映射。
type routeEntry struct {
	shardID int
	rng     Range
}

// routeTable 是不可变路由快照：entries 按 Range.Start 升序，
// 各区间互不重叠、首尾相接，共同覆盖整个键空间。
// 分裂提交时整体替换为新表，读路径永远不会看到正在修改的路由。
type routeTable struct {
	entries []routeEntry
}

// Lookup 返回 key 当前归属的分片 ID；找不到时返回 -1（根区间覆盖全空间，正常不会发生）。
func (t *routeTable) Lookup(key string) int {
	for i := range t.entries {
		if t.entries[i].rng.Contains(key) {
			return t.entries[i].shardID
		}
	}
	return -1
}
