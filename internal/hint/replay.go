// Replay 补送引擎：把队列里的提示并发投递给已恢复的目标节点。
package hint

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

// DeliverFunc 把一批同目标的提示投递给该目标。返回 nil 表示整批已被目标
// 接收；返回错误表示整批需要回滚重试。同一批内的提示属于同一目标，
// 因此目标恢复后的一次批量调用即可完成一个完整的补送单元。
type DeliverFunc func(ctx context.Context, target int, batch []Hint) error

// 补送引擎的哨兵与默认值。
var (
	// ErrClosed 表示引擎已关闭，不再接受新的补送请求。
	ErrClosed = errors.New("hint: replay closed")
	// ErrInvalidBatch 表示批大小非法。
	ErrInvalidBatch = errors.New("hint: invalid batch size")
	// ErrInvalidWorkers 表示并发数非法。
	ErrInvalidWorkers = errors.New("hint: invalid worker count")
	// ErrNilQueue 表示队列为空。
	ErrNilQueue = errors.New("hint: nil queue")

	// DefaultBatchSize 是单次投递的提示条数上限。1200 条事故规模按 128
	// 一批分成 10 批，尾批 1200%128=48 一次投完，不会退化。
	DefaultBatchSize = 128
	// DefaultWorkers 是同时补送的目标数上限：目标之间并行，单目标内部
	// 仍保持 FIFO。
	DefaultWorkers = 4
)

// ReplayConfig 控制补送引擎的并发与批大小。
type ReplayConfig struct {
	// BatchSize 单次投递上限，0 取 DefaultBatchSize；负值非法。
	BatchSize int
	// Workers 同时补送的目标数，0 取 DefaultWorkers；负值非法。
	Workers int
	// Clock 补送判定使用的时钟，nil 用 time.Now。注入它可确定性测时限。
	Clock func() time.Time
}

// ReplayStats 是一次补送引擎统计快照。
type ReplayStats struct {
	Batches     int64 `json:"batches"`  // 投递批次数（成功+失败）
	Calls       int64 `json:"calls"`    // 成功投递批次数
	Errors      int64 `json:"errors"`   // 失败投递批次数
	Inflight    int64 `json:"inflight"` // 当前正在补送的提示数
	BatchSize   int   `json:"batchSize"`
	Workers     int   `json:"workers"`
	Delivered   int64 `json:"delivered"`   // 已确认送达的提示数（同 Queue.Stats）
	PendingLeft int   `json:"pendingLeft"` // 仍存活（队列+在途）的提示数
}

// Replay 是提示补送引擎。并发安全。
type Replay struct {
	q       *Queue
	deliver DeliverFunc
	batch   int
	workers int
	clock   func() time.Time
	targets chan struct{} // 目标级并发上限

	mu       sync.Mutex
	closed   bool
	done     chan struct{} // 关闭信号，供后台循环与并发取额度退出
	shutdown chan struct{} // wg.Wait 完成后关闭，供并发 Close 调用者等待
	wg       sync.WaitGroup

	inflight atomic.Int64
	batches  atomic.Int64
	calls    atomic.Int64
	errorsN  atomic.Int64
}

// NewReplay 建补送引擎。q 与 deliver 均不能为空。
func NewReplay(q *Queue, deliver DeliverFunc, cfg ReplayConfig) (*Replay, error) {
	if q == nil {
		return nil, ErrNilQueue
	}
	if deliver == nil {
		return nil, ErrNilDeliver
	}
	if cfg.BatchSize < 0 {
		return nil, ErrInvalidBatch
	}
	if cfg.Workers < 0 {
		return nil, ErrInvalidWorkers
	}
	b := cfg.BatchSize
	if b == 0 {
		b = DefaultBatchSize
	}
	w := cfg.Workers
	if w == 0 {
		w = DefaultWorkers
	}
	clock := cfg.Clock
	if clock == nil {
		clock = time.Now
	}
	return &Replay{
		q:        q,
		deliver:  deliver,
		batch:    b,
		workers:  w,
		clock:    clock,
		targets:  make(chan struct{}, w),
		done:     make(chan struct{}),
		shutdown: make(chan struct{}),
	}, nil
}

func (r *Replay) nowMs() int { return int(r.clock().UnixNano() / int64(time.Millisecond)) }

// Stats 返回引擎与队列的联合快照。
func (r *Replay) Stats() ReplayStats {
	qs := r.q.Stats()
	return ReplayStats{
		Batches:     r.batches.Load(),
		Calls:       r.calls.Load(),
		Errors:      r.errorsN.Load(),
		Inflight:    r.inflight.Load(),
		BatchSize:   r.batch,
		Workers:     r.workers,
		Delivered:   qs.Delivered,
		PendingLeft: qs.Stored,
	}
}

// ReplayAll 把队列里 target 当前全部未过期提示补送完，返回成功送达条数与
// 失败回滚条数。
//
// 时限判定时刻在一次 ReplayAll 内固定为开始时刻：补送开始仍在时限内的提示，
// 不会因为补送本身耗时推进而在半途被判过期。已过期提示在取走时清理，
// 计入 expired（这是时限本身的语义，不是丢失）。
//
// 同一目标重复/并发调用不会重复投递：reserve 会在单把锁内把提示从待补送
// 集合搬进在途集合，并发观察者仍能在 Pending 里看到它们，直到确认送达
// 才单调减少。
func (r *Replay) ReplayAll(ctx context.Context, target int) (delivered, failed int) {
	if ctx == nil {
		ctx = context.Background()
	}
	if r.isClosed() {
		return 0, 0
	}
	if !r.acquireTarget(ctx) {
		return 0, 0
	}
	defer r.releaseTarget()
	return r.replayTarget(ctx, target)
}

// replayTarget 是 ReplayAll 的无并发额度内核，供 ReplayTargets 已持额度时复用。
func (r *Replay) replayTarget(ctx context.Context, target int) (delivered, failed int) {
	now := r.nowMs()
	for {
		if ctx.Err() != nil {
			return delivered, failed
		}
		batch, _ := r.q.reserve(target, now, r.batch)
		if len(batch) == 0 {
			return delivered, failed
		}
		r.inflight.Add(int64(len(batch)))
		r.batches.Add(1)
		hs := make([]Hint, len(batch))
		for i, res := range batch {
			hs[i] = res.h
		}
		err := r.deliver(ctx, target, hs)
		r.inflight.Add(-int64(len(batch)))
		if err != nil {
			r.errorsN.Add(1)
			r.q.release(batch)
			failed += len(batch)
			return delivered, failed
		}
		r.calls.Add(1)
		r.q.ack(batch)
		delivered += len(batch)
		if len(hs) < r.batch {
			return delivered, failed
		}
	}
}

// ReplayTargets 并发补送一组目标，返回成功送达条数合计与失败回滚条数合计。
// 并发度受 Workers 限制；任一目标失败不影响其它目标继续补送。
func (r *Replay) ReplayTargets(ctx context.Context, targets []int) (delivered, failed int) {
	if ctx == nil {
		ctx = context.Background()
	}
	if r.isClosed() {
		return 0, 0
	}
	var mu sync.Mutex
	var wg sync.WaitGroup
	for _, t := range targets {
		t := t
		if ctx.Err() != nil {
			break
		}
		if !r.acquireTarget(ctx) {
			break
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer r.releaseTarget()
			d, f := r.replayTarget(ctx, t)
			mu.Lock()
			delivered += d
			failed += f
			mu.Unlock()
		}()
	}
	wg.Wait()
	return delivered, failed
}

// Start 在后台按 interval 周期性地对 targets 做补送，直到 ctx 取消或 Close。
func (r *Replay) Start(ctx context.Context, targets []int, interval time.Duration) {
	if ctx == nil {
		ctx = context.Background()
	}
	if interval <= 0 {
		interval = time.Millisecond
	}
	// Add 必须与 Close 的 Wait 串行：同一把锁内先判定 closed 再 Add，
	// 避免在计数归零时并发 Add/Wait 触发 WaitGroup 误用。
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return
	}
	r.wg.Add(1)
	r.mu.Unlock()
	go func() {
		defer r.wg.Done()
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-r.done:
				return
			case <-ticker.C:
				if r.isClosed() {
					return
				}
				r.ReplayTargets(ctx, targets)
			}
		}
	}()
}

// Close 关闭引擎，等待后台循环退出；幂等。已取走但未确认的提示保持原 AtMs
// 留在在途集合，可被后续补送重新取走，或按 TTL 过期。
func (r *Replay) Close() {
	r.mu.Lock()
	if r.closed {
		shutdown := r.shutdown
		r.mu.Unlock()
		<-shutdown
		return
	}
	r.closed = true
	close(r.done)
	r.mu.Unlock()
	r.wg.Wait()
	close(r.shutdown)
}

func (r *Replay) isClosed() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.closed
}

// acquireTarget 取得一个目标级并发额度；ctx 取消时返回 false。
func (r *Replay) acquireTarget(ctx context.Context) bool {
	select {
	case r.targets <- struct{}{}:
		return true
	case <-ctx.Done():
		return false
	case <-r.done:
		return false
	}
}

func (r *Replay) releaseTarget() { <-r.targets }
