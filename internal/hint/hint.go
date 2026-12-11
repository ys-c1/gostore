// Package hint 做提示移交与补送时限。
package hint

// Hint 是一条待补送的写。
type Hint struct {
	Key    string
	Target int
	AtMs   int
}

// Expired 判断是否超过补送时限。
func Expired(h Hint, nowMs, ttlMs int) bool {
	if ttlMs <= 0 {
		return true
	}
	return nowMs-h.AtMs >= ttlMs
}

// Pending 返回未过期的提示数。
func Pending(hs []Hint, nowMs, ttlMs int) int {
	n := 0
	for _, h := range hs {
		if !Expired(h, nowMs, ttlMs) {
			n++
		}
	}
	return n
}
