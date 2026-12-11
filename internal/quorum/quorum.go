// Package quorum 做读写法定人数判定。
package quorum

// Config 是副本配置。
type Config struct {
	Nodes int
	W     int
	R     int
}

// Valid 判断读写集合是否必定相交。
func Valid(c Config) bool {
	if c.Nodes <= 0 || c.W <= 0 || c.R <= 0 {
		return false
	}
	return c.W+c.R > c.Nodes
}

// Quorum 返回多数派。
func Quorum(n int) int {
	if n <= 0 {
		return 0
	}
	return n/2 + 1
}
