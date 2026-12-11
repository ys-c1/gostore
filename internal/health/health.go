// Package health 做健康检查与误判抑制。
package health

// Probe 是一次探测。
type Probe struct {
	OK   bool
	AtMs int
}

// ConsecutiveFail 返回最长连续失败次数。
func ConsecutiveFail(ps []Probe) int {
	best, cur := 0, 0
	for _, p := range ps {
		if p.OK {
			cur = 0
			continue
		}
		cur++
		if cur > best {
			best = cur
		}
	}
	return best
}

// Unhealthy 连续失败达到阈值才判不健康。
func Unhealthy(ps []Probe, n int) bool {
	if n <= 0 {
		return false
	}
	return ConsecutiveFail(ps) >= n
}
