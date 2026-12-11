// Package rebalance 做数据再平衡与迁移速率控制。
package rebalance

// Plan 返回要迁移的键数：目标与现有之差。
func Plan(current, target int) int {
	d := target - current
	if d < 0 {
		return 0
	}
	return d
}

// Throttled 判断迁移速率是否需要限速。
func Throttled(perSec, limit int) bool {
	if limit <= 0 {
		return false
	}
	return perSec > limit
}
