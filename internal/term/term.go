// Package term 处理任期与投票。
package term

// State 是任期状态。
type State struct {
	Term     int
	VotedFor int
}

// Vote 判断能否投票给 candidate。
func Vote(s *State, candidate, candTerm int) bool {
	if candTerm < s.Term {
		return false
	}
	if candTerm > s.Term {
		s.Term = candTerm
		s.VotedFor = candidate
		return true
	}
	if s.VotedFor == -1 || s.VotedFor == candidate {
		s.VotedFor = candidate
		return true
	}
	return false
}

// StepDown 收到更高任期时降级。
func StepDown(s *State, newTerm int) bool {
	if newTerm <= s.Term {
		return false
	}
	s.Term = newTerm
	s.VotedFor = -1
	return true
}
