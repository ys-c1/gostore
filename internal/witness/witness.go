// Package witness 做见证节点与投票补足。
package witness

// Vote 是一次投票。
type Vote struct {
	Node    int
	Granted bool
	Witness bool
}

// Quorum 返回多数派大小。
func Quorum(n int) int {
	if n <= 0 {
		return 0
	}
	return n/2 + 1
}

// Enough 判断票数是否达到多数派。
func Enough(vs []Vote, voters int) bool {
	c := 0
	for _, v := range vs {
		if v.Granted {
			c++
		}
	}
	return c >= Quorum(voters)
}
