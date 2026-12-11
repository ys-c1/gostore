// Package merkle 做默克尔树对账。
package merkle

// Range 是一段摘要。
type Range struct {
	From int
	To   int
	Hash string
}

// Diff 返回摘要不同的区间下标。
func Diff(a, b []Range) []int {
	var out []int
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	for i := 0; i < n; i++ {
		if a[i].Hash != b[i].Hash {
			out = append(out, i)
		}
	}
	for i := n; i < len(a); i++ {
		out = append(out, i)
	}
	return out
}

// Bytes 返回差异区间的总字节数。
func Bytes(rs []Range, idx []int) int {
	n := 0
	for _, i := range idx {
		if i >= 0 && i < len(rs) {
			n += rs[i].To - rs[i].From
		}
	}
	return n
}
