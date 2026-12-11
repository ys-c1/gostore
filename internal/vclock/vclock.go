// Package vclock 做向量时钟与因果比较。
package vclock

// Clock 是向量时钟。
type Clock map[int]int

// HappensBefore 判断 a 是否因果先于 b。
func HappensBefore(a, b Clock) bool {
	if len(a) == 0 || len(b) == 0 {
		return false
	}
	strict := false
	for node, va := range a {
		vb := b[node]
		if va > vb {
			return false
		}
		if va < vb {
			strict = true
		}
	}
	for node, vb := range b {
		if _, ok := a[node]; !ok && vb > 0 {
			strict = true
		}
	}
	return strict
}

// Merge 合并两个时钟。
func Merge(a, b Clock) Clock {
	out := Clock{}
	for k, v := range a {
		out[k] = v
	}
	for k, v := range b {
		if v > out[k] {
			out[k] = v
		}
	}
	return out
}
