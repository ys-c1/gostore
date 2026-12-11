// Package antientropy 做反熵修复的差异选择。
package antientropy

// Range 是一段哈希。
type Range struct {
	From int
	To   int
	Hash string
}

// Differ 返回哈希不同的区间下标。
func Differ(local, remote []Range) []int {
	var out []int
	n := len(local)
	if len(remote) < n {
		n = len(remote)
	}
	for i := 0; i < n; i++ {
		if local[i].Hash != remote[i].Hash {
			out = append(out, i)
		}
	}
	for i := n; i < len(local); i++ {
		out = append(out, i)
	}
	return out
}

// RepairCost 估算修复代价：差异区间字节数。
func RepairCost(rs []Range, idx []int) int {
	n := 0
	for _, i := range idx {
		if i >= 0 && i < len(rs) {
			n += rs[i].To - rs[i].From
		}
	}
	return n
}
