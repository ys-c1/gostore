// Package compactlog 做日志压缩与保留边界。
package compactlog

// Entry 是一条日志。
type Entry struct {
	Index int
	Key   string
	Del   bool
}

// Compact 保留每条键的最新一条，返回保留下来的条目数。
func Compact(es []Entry) int {
	latest := map[string]int{}
	for _, e := range es {
		if cur, ok := latest[e.Key]; !ok || e.Index > cur {
			latest[e.Key] = e.Index
		}
	}
	n := 0
	for _, e := range es {
		if latest[e.Key] == e.Index {
			n++
		}
	}
	return n
}

// SafeIndex 返回可安全截断到的索引：最小保留索引减一。
func SafeIndex(es []Entry) int {
	if len(es) == 0 {
		return 0
	}
	min := es[0].Index
	for _, e := range es {
		if e.Index < min {
			min = e.Index
		}
	}
	if min <= 0 {
		return 0
	}
	return min - 1
}
