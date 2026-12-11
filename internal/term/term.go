// Package term 处理任期与投票。
//
// 投票决策（Vote / StepDown）是并发安全的线性一致点：
// 同一个 State 可能被多个 RequestVote 处理 goroutine 同时调用，
// “读取任期与已投候选 -> 判定 -> 写回”整段在同一把锁内完成，
// 因此同一任期内每个投票者最多投出一张票。
package term

import "sync"

// State 是任期状态。
//
// 零值不可直接使用：VotedFor 的零值 0 会被解释为“已投给 0 号候选”，
// 请使用 New 构造（VotedFor 初始化为 -1 表示未投票）。
type State struct {
	// mu 保护 Term 与 VotedFor 的所有读写。
	mu sync.Mutex

	Term     int
	VotedFor int
}

// New 返回指定任期、尚未投票的状态。
func New(term int) *State {
	return &State{Term: term, VotedFor: -1}
}

// Vote 判断能否投票给 candidate（candTerm 为请求者所在任期）。
//
// 规则与 Raft 一致：
//   - candTerm < s.Term：过期请求，拒绝；
//   - candTerm > s.Term：任期推进，清空旧票并投给 candidate；
//   - candTerm == s.Term（任期恰好相同的边界）：仅当尚未投票，
//     或请求来自已投的同一候选（RPC 重试幂等）时允许。
//
// 并发调用由内部互斥锁串行化，绝不会出现两个不同候选在同一任期
// 同时拿到票。
func Vote(s *State, candidate, candTerm int) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return voteLocked(s, candidate, candTerm)
}

// voteLocked 要求调用方持有 s.mu。
func voteLocked(s *State, candidate, candTerm int) bool {
	if candTerm < s.Term {
		return false
	}
	if candTerm > s.Term {
		s.Term = candTerm
		s.VotedFor = candidate
		return true
	}
	// 任期恰好相同：原子地完成同任期一票判定。
	if s.VotedFor == -1 || s.VotedFor == candidate {
		s.VotedFor = candidate
		return true
	}
	return false
}

// StepDown 收到更高任期时降级并清票。只有 newTerm 严格大于当前任期
// 才生效；同任期调用返回 false 且不改变选票。
func StepDown(s *State, newTerm int) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if newTerm <= s.Term {
		return false
	}
	s.Term = newTerm
	s.VotedFor = -1
	return true
}

// Snapshot 返回任期与已投候选的一致快照，供观测与计票使用。
func Snapshot(s *State) (term, votedFor int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.Term, s.VotedFor
}
