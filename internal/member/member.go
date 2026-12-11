// Package member 做成员变更与联合共识。
package member

// Set 是成员集合。
type Set struct {
	Old []int
	New []int
}

// Quorum 返回多数派大小。
func Quorum(n int) int {
	if n <= 0 {
		return 0
	}
	return n/2 + 1
}

// JointQuorum 返回联合共识需要的票数：新旧两套都要过半。
func JointQuorum(s Set) (int, int) {
	return Quorum(len(s.Old)), Quorum(len(s.New))
}

// Safe 判断变更后是否仍有交集可通信。
func Safe(s Set) bool {
	if len(s.Old) == 0 || len(s.New) == 0 {
		return false
	}
	in := map[int]bool{}
	for _, m := range s.Old {
		in[m] = true
	}
	for _, m := range s.New {
		if in[m] {
			return true
		}
	}
	return false
}
