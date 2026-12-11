// Package quorum 做读写法定人数判定与启动预检。
//
// 读写集合必定相交的充要条件是 W+R > N：两个大小分别为 W、R 的子集可以
// 完全不相交，当且仅当 W+R <= N。等号（W+R == N）同样可以不相交，
// 必须拒绝；奇数与偶数副本数使用同一判据，不做多数派特判，
// 因此偶数副本的边界不会被收紧或放宽。
package quorum

import "errors"

// Config 是副本配置。
type Config struct {
	Nodes int
	W     int
	R     int
}

var (
	// ErrNoNodes 表示副本数非正。
	ErrNoNodes = errors.New("quorum: 副本数必须为正")
	// ErrQuorumRange 表示读写副本数超出 1..Nodes。
	ErrQuorumRange = errors.New("quorum: 读写副本数必须在 1..副本数之间")
	// ErrDisjoint 表示读写集合可能完全不相交。
	ErrDisjoint = errors.New("quorum: 读写集合可能完全不相交")
)

// Validate 做启动预检：只接受任意读写集合都必定相交的配置。
//
// 判据用减法写成 W <= Nodes-R（等价于 W+R <= Nodes 判为不相交），
// 避免 W+R 在极大副本数下溢出；W、R 已先行限制在 1..Nodes，
// 所以 Nodes-R 不会为负，减法也不会溢出。
func Validate(c Config) error {
	if c.Nodes <= 0 {
		return ErrNoNodes
	}
	if c.W <= 0 || c.R <= 0 || c.W > c.Nodes || c.R > c.Nodes {
		return ErrQuorumRange
	}
	if c.W <= c.Nodes-c.R {
		return ErrDisjoint
	}
	return nil
}

// Valid 判断读写集合是否必定相交。只有 Validate 通过才为 true。
func Valid(c Config) bool { return Validate(c) == nil }

// MinIntersection 返回任意读写集合至少相交的副本数。
// 预检通过的配置返回值至少为 1；未通过返回 0。
func MinIntersection(c Config) int {
	if Validate(c) != nil {
		return 0
	}
	return c.W - (c.Nodes - c.R)
}

// Quorum 返回多数派。n/2+1 对奇偶副本数都成立：
// Quorum(4)=3、Quorum(5)=3、Quorum(6)=4。
func Quorum(n int) int {
	if n <= 0 {
		return 0
	}
	return n/2 + 1
}
