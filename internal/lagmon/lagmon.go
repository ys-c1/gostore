// Package lagmon 做复制滞后监控与告警判定。
package lagmon

import "sync"

// Sample 是一次滞后采样。
type Sample struct {
	LagMs int
	At    int
}

// Breach 返回超过阈值的采样数。
func Breach(ss []Sample, limit int) int {
	n := 0
	for _, s := range ss {
		if s.LagMs > limit {
			n++
		}
	}
	return n
}

// ShouldAlert 连续 n 次超阈值才告警。
func ShouldAlert(ss []Sample, limit, n int) bool {
	if n <= 0 {
		return false
	}
	cur := 0
	for _, s := range ss {
		if s.LagMs > limit {
			cur++
			if cur >= n {
				return true
			}
			continue
		}
		cur = 0
	}
	return false
}

// Reading 是一次复制滞后的“一致性快照”。所有字段来自复制循环在同一把
// 锁内结算出的同一份状态：CommitSeq/AppliedSeq 是一对不可拆分的计数器，
// Pending 必须恒等于二者之差，LagMs 是 AppliedSeq 对应提交时刻到 AtMs 的
// 年龄。旧实现让观测方分别读主端提交序号与远端应用序号两个裸 int，
// 并发复制时会读到“新提交 + 旧应用”的拼接对，滞后时而虚高时而被钳成 0，
// 不同观测者在同一时刻报出不同滞后。
//
// Reading 只含值类型字段，可以安全地按值拷贝传递。
type Reading struct {
	AtMs       int64  // 采样时刻（虚拟时钟或墙钟，由发布方统一）
	Version    uint64 // 单调递增的发布版本
	CommitSeq  uint64 // 主端已提交序号（含）
	AppliedSeq uint64 // 远端已连续应用序号（含）
	SentSeq    uint64 // 已送入链路的最高序号
	LagMs      int64  // 最后已应用条目的提交年龄
	Pending    int    // CommitSeq - AppliedSeq，积压条数
	LinkUp     bool   // 复制链路当前是否连通
}

// Coherent 校验快照内部自洽，供观测方/验收审计使用。
func (r Reading) Coherent() bool {
	if r.AppliedSeq > r.CommitSeq || r.SentSeq > r.CommitSeq {
		return false
	}
	if r.Pending != int(r.CommitSeq-r.AppliedSeq) {
		return false
	}
	if r.LagMs < 0 {
		return false
	}
	return true
}

// Gauge 是并发安全的滞后仪表：复制循环 Publish 完整快照，任意数量的
// 观测 goroutine 通过 Snapshot 拿到同一份不可变读数。
type Gauge struct {
	mu   sync.RWMutex
	cur  Reading
	have bool
}

// NewGauge 创建空仪表；在首次 Publish 前 Snapshot 返回 ok=false。
func NewGauge() *Gauge { return &Gauge{} }

// Publish 原子替换当前读数并返回存入的快照。Version 由调用方或仪表
// 统一递增都可以；这里统一在仪表内递增，保证观测方看到单调版本。
func (g *Gauge) Publish(r Reading) Reading {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.have {
		r.Version = g.cur.Version + 1
	} else {
		r.Version = 1
	}
	g.cur = r
	g.have = true
	return r
}

// Snapshot 返回当前读数；尚无读数时 ok=false。
func (g *Gauge) Snapshot() (r Reading, ok bool) {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return g.cur, g.have
}

// AlertTracker 是带状态的连续越限告警器：每次观测喂入一个滞后值，
// 连续 breachN 次超过 limit 才触发一次告警；回落立即清零，
// 避免单次抖动触发切换，也避免越限后永远告警。
type AlertTracker struct {
	limit    int
	breachN  int
	streak   int
	Alerting bool
}

// NewAlertTracker 创建告警器。breachN<=0 时每次越限即告警（调用方应
// 传入正整数；这里保留与 ShouldAlert 一致的防御语义）。
func NewAlertTracker(limit, breachN int) *AlertTracker {
	if breachN <= 0 {
		breachN = 1
	}
	return &AlertTracker{limit: limit, breachN: breachN}
}

// Observe 喂入一次滞后采样，返回本次是否处于告警态。
func (t *AlertTracker) Observe(lagMs int) bool {
	if lagMs > t.limit {
		t.streak++
		if t.streak >= t.breachN {
			t.Alerting = true
		}
	} else {
		t.streak = 0
		t.Alerting = false
	}
	return t.Alerting
}

// Streak 返回当前连续越限次数（测试与诊断用）。
func (t *AlertTracker) Streak() int { return t.streak }
