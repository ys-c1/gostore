// Package health 做健康检查与误判抑制。
package health

import "sync"

// Probe 是一次探测。
type Probe struct {
	OK   bool
	AtMs int
}

// ConsecutiveFail 返回最长连续失败次数。
func ConsecutiveFail(ps []Probe) int {
	best, cur := 0, 0
	for _, p := range ps {
		if p.OK {
			cur = 0
			continue
		}
		cur++
		if cur > best {
			best = cur
		}
	}
	return best
}

// Unhealthy 连续失败达到阈值才判不健康。
func Unhealthy(ps []Probe, n int) bool {
	if n <= 0 {
		return false
	}
	return ConsecutiveFail(ps) >= n
}

// State 是闸门的当前判定。
type State int

const (
	// StateHealthy 最近探测成功且采样新鲜。
	StateHealthy State = iota
	// StateDegraded 有失败但尚未达到连续阈值（抖动抑制窗口）。
	StateDegraded
	// StateUnhealthy 连续失败达到阈值，或采样超时未刷新。
	StateUnhealthy
)

// Gate 是带连续失败阈值与新鲜度保护的健康闸门，供复制链路/节点探测
// 并发使用。旧事故里链路 TCP 还在、复制已经停滞 8 秒，单纯的“探测成功”
// 会把复制面的故障掩盖掉；因此 Gate 只负责探测面，复制面的滞后/积压
// 由 crossdc.Evaluate 裁决，两者在切换协调器处合并。
type Gate struct {
	mu        sync.Mutex
	threshold int
	maxAgeMs  int64

	failStreak int
	lastOKAt   int64 // 最近一次成功探测时刻；0 表示从未成功
	lastAt     int64 // 最近一次任意探测时刻
	have       bool
	state      State
}

// NewGate 创建闸门。threshold<=0 时退化为“一次失败即不健康”；
// maxAgeMs>0 时，超过该时长没有新探测会判不健康（监控停摆边界）。
func NewGate(threshold int, maxAgeMs int64) *Gate {
	if threshold <= 0 {
		threshold = 1
	}
	return &Gate{threshold: threshold, maxAgeMs: maxAgeMs}
}

// Observe 记录一次探测结果并返回最新状态。
func (g *Gate) Observe(nowMs int64, ok bool) State {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.have = true
	g.lastAt = nowMs
	if ok {
		g.failStreak = 0
		g.lastOKAt = nowMs
		g.state = StateHealthy
		return g.state
	}
	g.failStreak++
	if g.failStreak >= g.threshold {
		g.state = StateUnhealthy
	} else {
		g.state = StateDegraded
	}
	return g.state
}

// Snapshot 在当前时刻复核新鲜度并返回状态。探测流中断（例如监控 goroutine
// 卡死）超过 maxAgeMs 时，即使最后一次探测是成功的，也判不健康。
func (g *Gate) Snapshot(nowMs int64) State {
	g.mu.Lock()
	defer g.mu.Unlock()
	if !g.have {
		return StateUnhealthy
	}
	if g.maxAgeMs > 0 && nowMs-g.lastAt > g.maxAgeMs {
		g.state = StateUnhealthy
		return g.state
	}
	return g.state
}

// FailStreak 返回当前连续失败次数。
func (g *Gate) FailStreak() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.failStreak
}
