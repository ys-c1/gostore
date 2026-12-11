// Package shardaffinity 做分片亲和与粘性。
package shardaffinity

// Pick 返回常规节点，失败时回退到备用节点。
func Pick(primary, backup int, primaryUp bool) int {
	if primaryUp {
		return primary
	}
	return backup
}

// Sticky 判断是否应保持粘性：原节点仍存活。
func Sticky(prev int, alive map[int]bool) bool {
	return alive[prev]
}
