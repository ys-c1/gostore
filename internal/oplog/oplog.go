// Package oplog 做操作日志序号与空洞检测。
package oplog

// Rec 是一条操作日志。
type Rec struct {
	Seq int
	OK  bool
}

// Gap 返回第一个断号位置，连续返回 -1。
func Gap(rs []Rec) int {
	for i := 1; i < len(rs); i++ {
		if rs[i].Seq != rs[i-1].Seq+1 {
			return i
		}
	}
	return -1
}

// Replayable 返回首个断号之前可回放的条数。
func Replayable(rs []Rec) int {
	i := Gap(rs)
	if i < 0 {
		return len(rs)
	}
	return i
}
