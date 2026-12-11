// Package failover 做故障切换与切回判定。
package failover

// Health 是节点健康。
type Health struct {
	ID     int
	Failed bool
	Since  int
}

// Switch 判断是否应切换到备份节点。
func Switch(h Health, nowMs, threshold int) bool {
	if !h.Failed || threshold <= 0 {
		return false
	}
	return nowMs-h.Since >= threshold
}

// Failback 判断能否切回原节点。
func Failback(h Health) bool { return !h.Failed }
