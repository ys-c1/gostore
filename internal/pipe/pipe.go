// Package pipe 做批量管道与批大小选择。
package pipe

// Batch 依据积压与上限给批大小。
func Batch(pending, max int) int {
	if pending <= 0 || max <= 0 {
		return 0
	}
	if pending < max {
		return pending
	}
	return max
}

// Backpressure 判断是否需要背压。
func Backpressure(inflight, limit int) bool {
	if limit <= 0 {
		return false
	}
	return inflight >= limit
}
