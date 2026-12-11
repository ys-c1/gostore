// Package readindex 做 ReadIndex 读与线性一致性校验。
package readindex

// Request 是一次读请求。
type Request struct {
	ReadIndex  int
	Applied    int
}

// Linearizable 判断能否在本地返回：已应用位置不小于读索引。
func Linearizable(r Request) bool {
	if r.ReadIndex < 0 {
		return false
	}
	return r.Applied >= r.ReadIndex
}

// Blocked 判断是否需等待。
func Blocked(r Request) bool { return !Linearizable(r) }
