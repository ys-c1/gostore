// Package election 做选举超时与随机化。
package election

// Timeout 返回带随机抖动的选举超时。
func Timeout(base, jitter, seed int) int {
	if base <= 0 {
		return 0
	}
	if jitter < 0 {
		jitter = 0
	}
	return base + (seed*7)%(jitter+1)
}

// Split 判断同一任期是否出现两个候选者。
func Split(candidates []int) (int, bool) {
	if len(candidates) < 2 {
		return 0, false
	}
	seen := map[int]int{}
	for _, t := range candidates {
		seen[t]++
	}
	for term, n := range seen {
		if n > 1 {
			return term, true
		}
	}
	return 0, false
}
