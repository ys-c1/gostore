// Package readonly 做只读副本与读扩展。
package readonly

// Replica 是一个副本。
type Replica struct {
	ID       int
	ReadOnly bool
	LagMs    int
}

// Serve 判断该副本能否承接读请求。
func Serve(r Replica, maxLagMs int) bool {
	if !r.ReadOnly {
		return false
	}
	if maxLagMs <= 0 {
		return false
	}
	return r.LagMs <= maxLagMs
}

// Pick 返回第一个可承接的副本，无则 -1。
func Pick(rs []Replica, maxLagMs int) int {
	for i, r := range rs {
		if Serve(r, maxLagMs) {
			return i
		}
	}
	return -1
}
