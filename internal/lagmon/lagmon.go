// Package lagmon 做复制滞后监控与告警判定。
package lagmon

// Sample 是一次滞后采样。
type Sample struct {
	LagMs int
	At    int
}

// Breach 返回连续超过阈值的采样数。
func Breach(ss []Sample, limit int) int {
	n := 0
	for _, s := range ss {
		if s.LagMs > limit {
			n++
		}
	}
	return n
}

// ShouldAlert 连续 n 次超阈值才告警。
func ShouldAlert(ss []Sample, limit, n int) bool {
	if n <= 0 {
		return false
	}
	cur := 0
	for _, s := range ss {
		if s.LagMs > limit {
			cur++
			if cur >= n {
				return true
			}
			continue
		}
		cur = 0
	}
	return false
}
