// Package replicate 做复制流水线与背压。
package replicate

// Pipeline 是复制窗口。
type Pipeline struct {
	InFlight int
	Max      int
}

// CanSend 判断能否再发一批。
func (p Pipeline) CanSend() bool {
	if p.Max <= 0 {
		return false
	}
	return p.InFlight < p.Max
}

// OnAck 确认后减少在途。
func (p *Pipeline) OnAck(n int) {
	p.InFlight -= n
	if p.InFlight < 0 {
		p.InFlight = 0
	}
}

// Lag 返回跟随者落后条数。
func Lag(leaderIndex, followerIndex int) int {
	d := leaderIndex - followerIndex
	if d < 0 {
		return 0
	}
	return d
}
