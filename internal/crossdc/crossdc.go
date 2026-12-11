// Package crossdc 做跨地域复制延迟与滞后判定。
package crossdc

// Stat 是一次跨域复制统计。
type Stat struct {
	LagMs   int
	Pending int
}

// Healthy 判断是否健康：滞后与积压都在阈值内。
func Healthy(s Stat, lagLimit, pendingLimit int) bool {
	if lagLimit <= 0 || pendingLimit <= 0 {
		return false
	}
	return s.LagMs <= lagLimit && s.Pending <= pendingLimit
}

// Catchup 估算追平秒数。
func Catchup(s Stat, perSec int) int {
	if perSec <= 0 || s.Pending <= 0 {
		return 0
	}
	return (s.Pending + perSec - 1) / perSec
}
