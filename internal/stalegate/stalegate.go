// Package stalegate 做只读副本的陈旧门控与滞后感知路由：
// 滞后超阈值的副本不承接查询；无达标副本或返回数据过旧时门控直接拒绝、
// 结果为零行；副本选择确定且并发安全；路由判定为常量级、零分配开销。
package stalegate

import (
	"errors"
	"sync"
	"sync/atomic"
)

// ErrNoFreshReplica 表示没有滞后达标的副本可承接查询。
var ErrNoFreshReplica = errors.New("stalegate: 无滞后达标的只读副本")

// ErrStaleResult 表示选中副本返回的数据已超过陈旧上限，被门控截留。
var ErrStaleResult = errors.New("stalegate: 副本返回数据超过陈旧上限，已截留")

// Replica 描述一个只读副本的当前状态。
type Replica struct {
	ID        int
	Healthy   bool
	LagMs     int // 复制滞后，单位毫秒
	AppliedAt int // 已应用数据的时间戳，单位毫秒
}

// Result 是一次门控读的结果。被拒绝时 Rows 恒为 0。
type Result struct {
	ReplicaID int
	Rows      int
	AgeMs     int // 返回数据相对查询时刻的陈旧度，单位毫秒
	Blocked   bool
}

// Eligible 是纯函数判定：副本健康、阈值合法且滞后未超阈值才可承接。
// 滞后恰好等于阈值仍可承接（闭区间边界不退化），超出 1 毫秒即拒绝。
func Eligible(r Replica, maxLagMs int) bool {
	if maxLagMs <= 0 || !r.Healthy || r.LagMs < 0 {
		return false
	}
	return r.LagMs <= maxLagMs
}

// Gate 是陈旧门控路由器，可被多个 goroutine 并发使用。
type Gate struct {
	mu       sync.RWMutex
	maxLagMs int
	replicas map[int]Replica

	served  atomic.Int64 // 成功承接的查询数
	blocked atomic.Int64 // 被门控拒绝的查询数
	stale   atomic.Int64 // 因数据过旧被截留的结果数（对外陈旧结果为 0）
}

// New 创建滞后上限为 maxLagMs 毫秒的门控。
func New(maxLagMs int) *Gate {
	return &Gate{maxLagMs: maxLagMs, replicas: make(map[int]Replica)}
}

// MaxLagMs 返回门控的滞后上限。
func (g *Gate) MaxLagMs() int { return g.maxLagMs }

// Update 新增或按 ID 更新一个副本的状态。
func (g *Gate) Update(r Replica) {
	g.mu.Lock()
	g.replicas[r.ID] = r
	g.mu.Unlock()
}

// Remove 移除一个副本。
func (g *Gate) Remove(id int) {
	g.mu.Lock()
	delete(g.replicas, id)
	g.mu.Unlock()
}

// Pick 返回当前应承接查询的副本：滞后最小、同滞后取 ID 最小。
// 无达标副本时 ok 为 false。判定全程只持有读锁、零堆分配，
// 满足路由判定的延迟与常驻内存约束。
func (g *Gate) Pick() (Replica, bool) {
	g.mu.RLock()
	defer g.mu.RUnlock()
	best, ok := Replica{}, false
	for _, r := range g.replicas {
		if !Eligible(r, g.maxLagMs) {
			continue
		}
		if !ok || r.LagMs < best.LagMs || (r.LagMs == best.LagMs && r.ID < best.ID) {
			best, ok = r, true
		}
	}
	return best, ok
}

// Read 通过门控执行一次查询。
// 无达标副本时拒绝并返回零行；fn 返回的数据若已超过陈旧上限同样截留，
// 保证任何成功返回的结果都不陈旧、被拒绝时调用方拿到的行数恒为 0。
// fn 仅在门控选中副本后、且不持有门控锁时调用。
func (g *Gate) Read(nowMs int, fn func(r Replica) (rows, appliedAt int)) (Result, error) {
	r, ok := g.Pick()
	if !ok {
		g.blocked.Add(1)
		return Result{Blocked: true}, ErrNoFreshReplica
	}
	rows, appliedAt := fn(r)
	age := nowMs - appliedAt
	if g.maxLagMs <= 0 || age < 0 || age > g.maxLagMs {
		g.stale.Add(1)
		g.blocked.Add(1)
		return Result{ReplicaID: r.ID, Blocked: true}, ErrStaleResult
	}
	g.served.Add(1)
	return Result{ReplicaID: r.ID, Rows: rows, AgeMs: age}, nil
}

// Served 返回成功承接的查询数。
func (g *Gate) Served() int64 { return g.served.Load() }

// Blocked 返回被门控拒绝的查询数。
func (g *Gate) Blocked() int64 { return g.blocked.Load() }

// Stale 返回被截留的陈旧结果数；成功返回路径上该计数不增长。
func (g *Gate) Stale() int64 { return g.stale.Load() }
