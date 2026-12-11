// Package restore 做恢复点选择与校验。
package restore

// Point 是一个恢复点。
type Point struct {
	Seq    int
	Bytes  int64
	Intact bool
}

// Pick 返回最新且完整的恢复点下标，无则 -1。
func Pick(ps []Point) int {
	best := -1
	for i, p := range ps {
		if !p.Intact {
			continue
		}
		if best < 0 || p.Seq > ps[best].Seq {
			best = i
		}
	}
	return best
}

// NeedsFull 判断是否缺少全量基线。
func NeedsFull(ps []Point, full bool) bool { return !full }
