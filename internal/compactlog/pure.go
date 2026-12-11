// Package compactlog 做日志压缩与保留边界。
//
// 本文件是无状态的保留边界纯函数；带持久化与并发控制的压缩引擎见 store.go。
package compactlog

// Entry 是一条日志。
type Entry struct {
	Index int
	Key   string
	Del   bool
}

// 保留规则：每个键只保留最新一条。索引相同（同一索引位置被重写）时，
// 后出现的条目生效——这是“单键日志”边界，必须稳定且可预测。
func latestOffset(es []Entry) map[string]int {
	pos := map[string]int{}
	for i, e := range es {
		if cur, ok := pos[e.Key]; !ok || e.Index >= es[cur].Index {
			pos[e.Key] = i
		}
	}
	return pos
}

// Compact 保留每条键的最新一条，返回保留下来的条目数。
// 每个键恰好计数一次，包括索引相同的重写条目，绝不会跨键只留一条。
func Compact(es []Entry) int {
	return len(latestOffset(es))
}

// Retained 返回保留下来的条目，保持其在原日志中的相对顺序。
func Retained(es []Entry) []Entry {
	pos := latestOffset(es)
	keep := make(map[int]struct{}, len(pos))
	for _, p := range pos {
		keep[p] = struct{}{}
	}
	out := make([]Entry, 0, len(keep))
	for i, e := range es {
		if _, ok := keep[i]; ok {
			out = append(out, e)
		}
	}
	return out
}

// SafeIndex 返回可安全截断到的索引：保留条目中的最小索引减一。
// 即截断后不会误删任何键的最新值；空日志返回 0。
// 必须按“保留条目”而非全部条目计算：单键日志只留最新一条时，
// 此前所有旧版本都可截断，安全点是最新索引减一。
func SafeIndex(es []Entry) int {
	kept := Retained(es)
	if len(kept) == 0 {
		return 0
	}
	min := kept[0].Index
	for _, e := range kept[1:] {
		if e.Index < min {
			min = e.Index
		}
	}
	if min <= 0 {
		return 0
	}
	return min - 1
}
