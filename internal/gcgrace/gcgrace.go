// Package gcgrace 做墓碑宽限期与清理安全判定。
package gcgrace

// Tomb 是一条墓碑。
type Tomb struct {
	Key    string
	AtMs   int
	SeenBy map[int]bool
}

// Safe 判断是否可清理：所有副本都已见过。
func Safe(t Tomb, replicas int) bool {
	if replicas <= 0 {
		return false
	}
	return len(t.SeenBy) >= replicas
}

// GraceLeft 返回剩余宽限毫秒数。
func GraceLeft(t Tomb, nowMs, grace int) int {
	if grace <= 0 {
		return 0
	}
	left := t.AtMs + grace - nowMs
	if left < 0 {
		return 0
	}
	return left
}
