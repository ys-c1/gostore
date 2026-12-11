// Package transfer 做领导者转移与确认。
package transfer

// State 是转移状态。
type State struct {
	Leader    int
	Target    int
	Acked     bool
	TimeoutMs int
}

// CanTransfer 判断能否发起转移：目标存在且不是自己。
func CanTransfer(leader, target int) bool {
	return leader != target
}

// Done 判断转移是否完成。
func Done(s State, nowMs int) bool {
	if s.Acked {
		return true
	}
	if s.TimeoutMs <= 0 {
		return false
	}
	return nowMs >= s.TimeoutMs
}
