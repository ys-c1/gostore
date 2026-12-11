// Package hint 做提示移交与补送时限。
//
// 目标节点离线期间，写入不直接丢弃，而是记成一条 Hint；等目标恢复后再
// 由补送引擎投递给它。本包分两层能力：
//
//   - Expired / Pending：无状态的时限判定纯函数（既有调用方继续使用）；
//   - Queue / Replay：真正运行的提示缓冲与补送引擎，有界、并发安全。
//
// 时限口径（两层完全一致）：TTL 从每条写自己的写入时刻 AtMs 起算，
// nowMs-AtMs >= ttlMs 即过期；nowMs == AtMs+ttlMs 的精确边界已经过期，
// 不保留任何“最后一毫秒”的宽限。AtMs 一旦记录就不再改变——入队、容量
// 满重试、补送失败回滚都不会重新给它打时间戳，否则离线较久的提示会在
// 节点回来的瞬间被集体判过期（事故根因）。
//
// 内存口径：Queue 的容量是硬上界，任意时刻存活的提示数不超过 capacity；
// 容量满时 Record 返回 ErrFull，由调用方决定重试或拒绝，绝不静默丢弃。
package hint

import (
	"errors"
	"sync"
	"sync/atomic"
)

// 队列错误哨兵。
var (
	// ErrInvalidTTL 表示 ttlMs 非正。
	ErrInvalidTTL = errors.New("hint: ttl must be positive")
	// ErrInvalidCapacity 表示 capacity 非正。
	ErrInvalidCapacity = errors.New("hint: capacity must be positive")
	// ErrFull 表示队列已达容量上限，本次提示未被接收（调用方可重试）。
	ErrFull = errors.New("hint: queue capacity full")
	// ErrInvalidHint 表示提示非法（空键或负的写入时刻）。
	ErrInvalidHint = errors.New("hint: invalid hint")
	// ErrNilDeliver 表示补送回调为空。
	ErrNilDeliver = errors.New("hint: nil deliver func")
)

// DefaultCapacity 是队列容量的默认值：1200 条事故规模之上留足余量，
// 同时把常驻占用钉在确定上界（128KiB 级别的提示记录，远低于 32MB）。
const DefaultCapacity = 1 << 17

// Queue 是按目标节点分组的提示缓冲。
//
// 并发约定：Record / Pending / CountPending / Sweep / Export / Import 与
// 补送的 reserve/ack/release 全部在 q.mu 下完成状态迁移；被补送引擎取走
// 但尚未确认的提示仍计入 Pending，因此并发观察者在补送进行中看到的提示
// 数不会出现“消失-再出现”的抖动，补送成功确认的瞬间才单调减少。
type Queue struct {
	ttlMs    int
	capacity int

	mu       sync.Mutex
	byTarget map[int][]Hint
	inflight map[uint64]Hint
	nextID   uint64
	stored   int // 队列中 + 补送在途的提示总数（容量口径）

	stats queueStats
}

// queueStats 是包级计数器，均可用 atomic 无锁读取。
type queueStats struct {
	recorded  atomic.Int64
	delivered atomic.Int64
	expired   atomic.Int64
	rejected  atomic.Int64
	failed    atomic.Int64
}

// Stats 是一次累计统计快照。
type Stats struct {
	Recorded  int64 `json:"recorded"`  // 成功入队的提示数
	Delivered int64 `json:"delivered"` // 成功补送并确认的提示数
	Expired   int64 `json:"expired"`   // 超过时限被清理的提示数
	Rejected  int64 `json:"rejected"`  // 因容量上限被拒绝的提示数
	Failed    int64 `json:"failed"`    // 补送失败并回滚的提示数
	Stored    int   `json:"stored"`    // 当前存活（队列+在途）提示数
	Capacity  int   `json:"capacity"`
	TTLMs     int   `json:"ttlMs"`
}

// NewQueue 建一个 TTL 固定、容量有界的提示队列。
func NewQueue(ttlMs, capacity int) (*Queue, error) {
	if ttlMs <= 0 {
		return nil, ErrInvalidTTL
	}
	if capacity <= 0 {
		return nil, ErrInvalidCapacity
	}
	return &Queue{
		ttlMs:    ttlMs,
		capacity: capacity,
		byTarget: make(map[int][]Hint),
		inflight: make(map[uint64]Hint),
	}, nil
}

// TTLMS 返回队列的补送时限。
func (q *Queue) TTLMS() int { return q.ttlMs }

// Capacity 返回队列容量硬上界。
func (q *Queue) Capacity() int { return q.capacity }

// Record 记录一条提示。h.AtMs 必须是该写实际发生的时刻，本方法不会改动它。
func (q *Queue) Record(h Hint) error {
	if h.Key == "" || h.AtMs < 0 {
		return ErrInvalidHint
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.stored >= q.capacity {
		q.stats.rejected.Add(1)
		return ErrFull
	}
	q.byTarget[h.Target] = append(q.byTarget[h.Target], h)
	q.stored++
	q.stats.recorded.Add(1)
	return nil
}

// RecordWrite 以 nowMs 作为写入时刻记录一条提示，是避免调用方漏填 AtMs 的
// 便捷入口。TTL 从此刻起算。
func (q *Queue) RecordWrite(key string, target, nowMs int) error {
	return q.Record(Hint{Key: key, Target: target, AtMs: nowMs})
}

// Pending 返回目标 target 在 nowMs 时刻仍可补送的提示数（含补送在途）。
// 过期提示不计入。
func (q *Queue) Pending(target, nowMs int) int {
	q.mu.Lock()
	defer q.mu.Unlock()
	n := 0
	for _, h := range q.byTarget[target] {
		if !Expired(h, nowMs, q.ttlMs) {
			n++
		}
	}
	for _, h := range q.inflight {
		if h.Target == target && !Expired(h, nowMs, q.ttlMs) {
			n++
		}
	}
	return n
}

// PendingAll 返回全部目标在 nowMs 时刻仍可补送的提示数（含补送在途）。
func (q *Queue) PendingAll(nowMs int) int {
	q.mu.Lock()
	defer q.mu.Unlock()
	n := 0
	for _, hs := range q.byTarget {
		for _, h := range hs {
			if !Expired(h, nowMs, q.ttlMs) {
				n++
			}
		}
	}
	for _, h := range q.inflight {
		if !Expired(h, nowMs, q.ttlMs) {
			n++
		}
	}
	return n
}

// PendingCounts 是一次单锁快照：Total 恒等于 ByTarget 各值之和。
// 并发补送期间观察者据此得到自洽的提示数，不会把同一目标重复计数。
type PendingCounts struct {
	Total    int         `json:"total"`
	ByTarget map[int]int `json:"byTarget"`
}

// CountPending 在 nowMs 时刻对全部目标做一次一致性计数快照。
func (q *Queue) CountPending(nowMs int) PendingCounts {
	q.mu.Lock()
	defer q.mu.Unlock()
	out := PendingCounts{ByTarget: make(map[int]int)}
	for target, hs := range q.byTarget {
		for _, h := range hs {
			if !Expired(h, nowMs, q.ttlMs) {
				out.ByTarget[target]++
				out.Total++
			}
		}
	}
	for _, h := range q.inflight {
		if !Expired(h, nowMs, q.ttlMs) {
			out.ByTarget[h.Target]++
			out.Total++
		}
	}
	return out
}

// Sweep 清理 nowMs 时刻已过期的提示，返回清理条数。补送失败回滚的提示
// 在 AtMs 不变的前提下，可能在后续 Sweep 中因超时被清理（这是时限本身的
// 语义，不是丢失）。
func (q *Queue) Sweep(nowMs int) int {
	q.mu.Lock()
	defer q.mu.Unlock()
	removed := 0
	for target, hs := range q.byTarget {
		keep := hs[:0]
		for _, h := range hs {
			if Expired(h, nowMs, q.ttlMs) {
				removed++
				continue
			}
			keep = append(keep, h)
		}
		if len(keep) == 0 {
			delete(q.byTarget, target)
			continue
		}
		q.byTarget[target] = keep
	}
	q.stored -= removed
	if removed > 0 {
		q.stats.expired.Add(int64(removed))
	}
	return removed
}

// Stored 返回当前存活（队列 + 补送在途）的提示数，含已过期但尚未清理的。
func (q *Queue) Stored() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.stored
}

// Stats 返回累计统计快照。
func (q *Queue) Stats() Stats {
	q.mu.Lock()
	stored := q.stored
	q.mu.Unlock()
	return Stats{
		Recorded:  q.stats.recorded.Load(),
		Delivered: q.stats.delivered.Load(),
		Expired:   q.stats.expired.Load(),
		Rejected:  q.stats.rejected.Load(),
		Failed:    q.stats.failed.Load(),
		Stored:    stored,
		Capacity:  q.capacity,
		TTLMs:     q.ttlMs,
	}
}

// Export 导出 nowMs 时刻仍未过期的提示（保持原 AtMs，供持久化/迁移后恢复）。
// Export 不改变队列状态。
func (q *Queue) Export(nowMs int) []Hint {
	q.mu.Lock()
	defer q.mu.Unlock()
	out := make([]Hint, 0, q.stored)
	for _, hs := range q.byTarget {
		for _, h := range hs {
			if !Expired(h, nowMs, q.ttlMs) {
				out = append(out, h)
			}
		}
	}
	for _, h := range q.inflight {
		if !Expired(h, nowMs, q.ttlMs) {
			out = append(out, h)
		}
	}
	return out
}

// Import 把一批提示按原样（保留 AtMs）放回队列，返回成功与因容量被拒的条数。
// 恢复时必须走这里，不能用当前时刻重新给 AtMs 打戳，否则离线期间写入的
// 提示会在恢复后被整体误判过期。
func (q *Queue) Import(hs []Hint) (added, rejected int) {
	for _, h := range hs {
		if err := q.Record(h); err != nil {
			rejected++
			continue
		}
		added++
	}
	return added, rejected
}

// reservation 是一次补送取走的提示及在途编号。
type reservation struct {
	id uint64
	h  Hint
}

// reserve 在 nowMs 时刻取走目标 target 至多 limit 条未过期提示，顺带清理
// 该目标已过期的提示。判定时刻 nowMs 在一次补送内固定，因此“补送开始时仍
// 在时限内”的提示不会因补送耗时推进而在半途被判过期。
func (q *Queue) reserve(target, nowMs, limit int) (batch []reservation, expired int) {
	q.mu.Lock()
	defer q.mu.Unlock()
	hs := q.byTarget[target]
	if len(hs) == 0 || limit <= 0 {
		return nil, 0
	}
	keep := hs[:0]
	for _, h := range hs {
		if Expired(h, nowMs, q.ttlMs) {
			expired++
			continue
		}
		keep = append(keep, h)
	}
	q.byTarget[target] = keep
	q.stored -= expired
	if expired > 0 {
		q.stats.expired.Add(int64(expired))
	}
	n := limit
	if n > len(keep) {
		n = len(keep)
	}
	batch = make([]reservation, n)
	for i := 0; i < n; i++ {
		id := q.nextID
		q.nextID++
		batch[i] = reservation{id: id, h: keep[i]}
		q.inflight[id] = keep[i]
	}
	rest := keep[n:]
	if len(rest) == 0 {
		delete(q.byTarget, target)
	} else {
		q.byTarget[target] = rest
	}
	return batch, expired
}

// ack 确认一批提示已成功补送，从在途集合移除并计入 delivered。
func (q *Queue) ack(batch []reservation) {
	q.mu.Lock()
	defer q.mu.Unlock()
	for _, r := range batch {
		delete(q.inflight, r.id)
	}
	q.stored -= len(batch)
	q.stats.delivered.Add(int64(len(batch)))
}

// release 把补送失败的一批提示按原顺序放回队首，保留原 AtMs。
func (q *Queue) release(batch []reservation) {
	q.mu.Lock()
	defer q.mu.Unlock()
	for _, r := range batch {
		delete(q.inflight, r.id)
	}
	// 按目标分组后整体前置，保持批内 FIFO 与原 AtMs。
	groups := make(map[int][]Hint)
	order := make([]int, 0, len(batch))
	for _, r := range batch {
		t := r.h.Target
		if _, ok := groups[t]; !ok {
			order = append(order, t)
		}
		groups[t] = append(groups[t], r.h)
	}
	for _, t := range order {
		q.byTarget[t] = append(groups[t], q.byTarget[t]...)
	}
	q.stats.failed.Add(int64(len(batch)))
}
