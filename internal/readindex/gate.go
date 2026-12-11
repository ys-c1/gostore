// Package readindex 做 ReadIndex 读与线性一致性校验。
//
// ReadIndex 读的正确性依赖一个前置条件：读请求拿到读索引后，必须等本地
// 应用位置真正推进到该索引，才能读取并返回数据。只在入口用纯函数判一下、
// 判完仍然直接返回，就会把已提交但尚未应用到本地的日志漏读或错读出去。
//
// Gate 把“判定 + 等待”合成一条读路径：
//
//   - Applied >= ReadIndex 时走原子快路径，直接读取，判定为常数级、零分配；
//   - Applied < ReadIndex 时挂起调用方，直到应用位置追平，绝不调用读取函数；
//   - 超时或非法索引一律返回零行，读到未应用数据的条数恒为 0；
//   - 应用位置由唯一的 applier 单调推进，读侧只观察不修改，并发读看到的
//     索引单调一致，Applied 恰好等于 ReadIndex 时立即返回、不退化。
//
// 等待者只挂在门内部的一条广播通道上，不按请求堆积状态；没有等待者时
// Advance 不分配、不通知，常驻内存与请求量无关。
package readindex

import (
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

var (
	// ErrBadIndex 表示读索引为负，请求无法成立。
	ErrBadIndex = errors.New("readindex: 读索引不能为负")
	// ErrNotCaughtUp 表示在超时前本地应用位置仍未追平读索引。
	// 返回该错误时读取函数从未被调用，调用方拿到的行数恒为 0。
	ErrNotCaughtUp = errors.New("readindex: 本地应用位置未追平读索引")
)

// Stats 是 Gate 的累计计数，可在任意时刻并发读取。
type Stats struct {
	// Served 是追平后成功返回数据的读次数。
	Served int64
	// Waited 是真正挂起等待过的读次数（含等待后超时的）。
	Waited int64
	// TimedOut 是等待超时、返回 ErrNotCaughtUp 的读次数。
	TimedOut int64
	// Rejected 是读索引非法、直接拒绝的读次数。
	Rejected int64
	// MaxWaiters 是并发等待者的历史峰值。
	MaxWaiters int64
}

// Gate 是读索引等待门。零值即可使用，可被多个 goroutine 并发读；
// 应用位置只应由单个 applier 通过 Advance 单调推进。
type Gate struct {
	applied atomic.Int64

	mu      sync.Mutex
	ch      chan struct{} // 有等待者时的广播通道，追平即关闭并置空
	waiters int           // 当前等待者数量，受 mu 保护

	served     atomic.Int64
	waited     atomic.Int64
	timedOut   atomic.Int64
	rejected   atomic.Int64
	maxWaiters atomic.Int64
}

// New 创建一个初始应用位置为 0 的等待门。
func New() *Gate { return &Gate{} }

// Applied 返回当前已应用位置。并发安全、无锁。
func (g *Gate) Applied() int64 { return g.applied.Load() }

// CaughtUp 判断本地应用位置是否已追平该读索引。只做一次原子读。
func (g *Gate) CaughtUp(readIndex int64) bool {
	return readIndex >= 0 && g.applied.Load() >= readIndex
}

// Advance 由 applier 推进已应用位置。只前进不后退：to 不大于当前值时
// 返回 false。有等待者时关闭广播通道唤醒全部等待者；无等待者时不分配。
func (g *Gate) Advance(to int64) bool {
	if to < 0 {
		return false
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if to <= g.applied.Load() {
		return false
	}
	g.applied.Store(to)
	if g.waiters > 0 && g.ch != nil {
		close(g.ch)
		g.ch = nil
	}
	return true
}

// ReadResult 是一次读的结果。任何错误路径上 Rows 恒为 0。
type ReadResult struct {
	// Rows 是读取函数返回的行数；错误时恒为 0。
	Rows int
	// ReadIndex 是本次读请求的读索引。
	ReadIndex int64
	// Applied 是判定返回时观察到的本地应用位置，必不小于 ReadIndex。
	Applied int64
	// Waited 是从进入读到判定完成的耗时（含挂起等待）。
	Waited time.Duration
}

// Read 在本地应用位置追平 readIndex 后调用 fn 读取数据。
//
// fn 收到判定时刻的应用位置，应据此读取快照，保证返回内容不含该位置之后
// 的条目。timeout <= 0 表示一直等待直到追平；timeout > 0 时超时返回
// ErrNotCaughtUp，且 fn 不会被调用。
//
// 快路径只做一次原子读与一次时间采样：已追平时不建通道、不加锁、不分配。
func (g *Gate) Read(readIndex int64, timeout time.Duration, fn func(applied int64) int) (ReadResult, error) {
	if readIndex < 0 {
		g.rejected.Add(1)
		return ReadResult{ReadIndex: readIndex}, ErrBadIndex
	}
	start := time.Now()
	applied, blocked, err := g.waitUntil(readIndex, timeout)
	if blocked {
		g.waited.Add(1)
	}
	if err != nil {
		g.timedOut.Add(1)
		return ReadResult{ReadIndex: readIndex, Applied: applied, Waited: time.Since(start)}, err
	}
	var rows int
	if fn != nil {
		rows = fn(applied)
	}
	g.served.Add(1)
	return ReadResult{Rows: rows, ReadIndex: readIndex, Applied: applied, Waited: time.Since(start)}, nil
}

// WaitUntil 只等待本地应用位置追平 readIndex，不读取数据。
// 成功返回判定时刻的应用位置；超时返回 ErrNotCaughtUp 与当时的应用位置。
// timeout 语义同 Read。
func (g *Gate) WaitUntil(readIndex int64, timeout time.Duration) (int64, error) {
	if readIndex < 0 {
		g.rejected.Add(1)
		return g.applied.Load(), ErrBadIndex
	}
	applied, blocked, err := g.waitUntil(readIndex, timeout)
	if blocked {
		g.waited.Add(1)
	}
	if err != nil {
		g.timedOut.Add(1)
	}
	return applied, err
}

// Stats 返回累计计数快照。
func (g *Gate) Stats() Stats {
	return Stats{
		Served:     g.served.Load(),
		Waited:     g.waited.Load(),
		TimedOut:   g.timedOut.Load(),
		Rejected:   g.rejected.Load(),
		MaxWaiters: g.maxWaiters.Load(),
	}
}

// waitUntil 是等待的唯一实现。返回是否挂起过（blocked）。
//
// 无锁快路径；需要等待时才持锁登记等待者并抓取广播通道。登记与
// Advance 的“更新位置 + 关通道”在同一把锁下完成，因此不会丢唤醒：
// 要么读者在锁内看到新位置直接返回，要么抓到的是一定会被关闭的通道。
func (g *Gate) waitUntil(target int64, timeout time.Duration) (int64, bool, error) {
	if cur := g.applied.Load(); cur >= target {
		return cur, false, nil
	}

	var deadline <-chan time.Time
	if timeout > 0 {
		timer := time.NewTimer(timeout)
		defer timer.Stop()
		deadline = timer.C
	}

	for {
		g.mu.Lock()
		if cur := g.applied.Load(); cur >= target {
			g.mu.Unlock()
			return cur, true, nil
		}
		ch := g.ch
		if ch == nil {
			ch = make(chan struct{})
			g.ch = ch
		}
		g.waiters++
		if n := int64(g.waiters); n > g.maxWaiters.Load() {
			g.maxWaiters.Store(n)
		}
		g.mu.Unlock()

		select {
		case <-ch:
			g.releaseWaiter()
		case <-deadline:
			g.mu.Lock()
			g.releaseWaiterLocked()
			cur := g.applied.Load()
			g.mu.Unlock()
			// 超时与追平可能同时发生；以应用位置为准，避免边界误报。
			if cur >= target {
				return cur, true, nil
			}
			return cur, true, ErrNotCaughtUp
		}
	}
}

// releaseWaiter 登记一个已结束的等待者。
func (g *Gate) releaseWaiter() {
	g.mu.Lock()
	g.releaseWaiterLocked()
	g.mu.Unlock()
}

// releaseWaiterLocked 递减等待者计数；已是最后一个时回收空闲广播通道。
// 回收后若仍有等待者到达，会重新建立通道，不影响正确性。
func (g *Gate) releaseWaiterLocked() {
	g.waiters--
	if g.waiters == 0 && g.ch != nil {
		g.ch = nil
	}
}
