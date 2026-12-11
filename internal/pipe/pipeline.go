// Package pipe 做批量管道与批大小选择。
//
// 事故形态：积压 8000 条时旧实现一次全取，单批 8000 条直接打满下游，
// 触发 300 次下游超时。本包提供两层能力：
//
//   - Batch / Backpressure：无状态的批大小与背压判定（纯函数，便于单测）；
//   - Pipeline：有界并发批量管道。所有分发批次严格不超过 Config.MaxBatch，
//     队列有界并对生产者背压；未满批由 Linger 最大等待或 Flush 立即冲刷，
//     因而“积压小于批上限”的尾批不会被饿死；每次下游调用带批超时上下文，
//     超时被计数并可观测。
package pipe

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

// 验收口径对应的默认值。数值与 scripts/verify.sh、cmd/pipeverify 的量化门禁一致。
const (
	// DefaultMaxBatch 是单批条数硬上限的默认值：无论积压多大，一次下游调用
	// 最多取这么多条，从根上杜绝“8000 条一次全取”。
	DefaultMaxBatch = 256
	// DefaultQueueCap 是待处理队列容量上限：队列有界，满时 Submit 阻塞背压，
	// 保证常驻内存有确定上界，而不是随积压无限增长。
	DefaultQueueCap = 4096
	// DefaultLinger 是未满批的最大等待时间：到达首条后最多等这么久就冲刷尾批，
	// 避免“凑不满一批就永远不发”的边界退化。
	DefaultLinger = 2 * time.Millisecond
	// DefaultBatchTimeout 是单次下游批量调用的超时预算。
	DefaultBatchTimeout = 5 * time.Millisecond
)

var (
	// ErrClosed 表示管道已 Close，不再接受提交。
	ErrClosed = errors.New("pipe: pipeline closed")
	// ErrInvalidConfig 表示配置非法。
	ErrInvalidConfig = errors.New("pipe: invalid pipeline config")
	// ErrDownstreamTimeout 是下游在批超时预算内未能处理完一批时返回的哨兵错误。
	// 测试/验收里的下游模型用它确定性地复现“大批 → 超时”。
	ErrDownstreamTimeout = errors.New("pipe: downstream batch timeout")
)

// Item 是管道中流动的标准记录。ID 用于并发场景下的不丢不重对账；
// Payload 为业务负载，可为 nil（管道只持有切片头，不复制负载字节）。
type Item struct {
	ID      uint64
	Payload []byte
}

// Downstream 消费一个批次。实现必须在 Process 返回前用完 batch，
// 不得持有切片引用（需要保留时自行拷贝），因为管道会复用批底层数组。
type Downstream[T any] interface {
	Process(ctx context.Context, batch []T) error
}

// DownstreamFunc 把普通函数适配成 Downstream。
type DownstreamFunc[T any] func(ctx context.Context, batch []T) error

// Process 实现 Downstream。
func (f DownstreamFunc[T]) Process(ctx context.Context, batch []T) error {
	return f(ctx, batch)
}

// Config 控制管道的批上限、队列上界、尾批等待与下游超时。
type Config struct {
	// MaxBatch 单批硬上限，<=0 取 DefaultMaxBatch；负值非法。
	MaxBatch int
	// QueueCap 待处理队列容量，<=0 取 DefaultQueueCap；负值非法。
	QueueCap int
	// Linger 未满批最大等待，<=0 取 DefaultLinger；负值非法。
	Linger time.Duration
	// BatchTimeout 单次下游调用超时，<=0 取 DefaultBatchTimeout；负值非法。
	BatchTimeout time.Duration
	// BaseContext 作为批超时上下文的父上下文；nil 用 context.Background。
	BaseContext context.Context
	// OnError 在某次下游调用失败时回调（计数之外的旁路观测），可为 nil。
	OnError func(batchSize int, err error)
}

func (c Config) withDefaults() (Config, error) {
	if c.MaxBatch < 0 || c.QueueCap < 0 || c.Linger < 0 || c.BatchTimeout < 0 {
		return c, ErrInvalidConfig
	}
	if c.MaxBatch == 0 {
		c.MaxBatch = DefaultMaxBatch
	}
	if c.QueueCap == 0 {
		c.QueueCap = DefaultQueueCap
	}
	if c.Linger == 0 {
		c.Linger = DefaultLinger
	}
	if c.BatchTimeout == 0 {
		c.BatchTimeout = DefaultBatchTimeout
	}
	if c.BaseContext == nil {
		c.BaseContext = context.Background()
	}
	return c, nil
}

// Stats 是管道的可观测计数快照。所有计数都是单调的原子计数。
type Stats struct {
	// Submitted 成功进入队列的条数。
	Submitted int64
	// Batches 实际发起的下游批次数。
	Batches int64
	// Items 实际交给下游的条数（等于各批大小之和）。
	Items int64
	// Timeouts 下游超时次数（context.DeadlineExceeded 或 ErrDownstreamTimeout）。
	Timeouts int64
	// Errors 下游返回的全部错误次数（含超时）。
	Errors int64
	// Queued 采样瞬间队列中等待的条数（近似值）。
	Queued int
}

// Pipeline 是有界并发批量管道：多个生产者并发 Submit，单个分发协程
// 按“满 MaxBatch 立即成批 / 尾批按 Linger 或 Flush 冲刷”的规则成批，
// 顺序调用下游。单分发协程使批大小边界确定、无锁化热路径，也让
// “并发提交观测到的批大小一致”成为可证明的性质。
type Pipeline[T any] struct {
	cfg       Config
	down      Downstream[T]
	baseCtx   context.Context
	queue     chan T
	flushCh   chan struct{}
	closeCh   chan struct{}
	closeOnce sync.Once
	wg        sync.WaitGroup

	closing atomic.Bool

	submitted atomic.Int64
	batches   atomic.Int64
	items     atomic.Int64
	timeouts  atomic.Int64
	errors    atomic.Int64
}

// NewPipeline 创建并启动管道的分发协程。调用方最终必须调用 Close
// 以排空队列、冲刷尾批并回收协程。
func NewPipeline[T any](cfg Config, down Downstream[T]) (*Pipeline[T], error) {
	c, err := cfg.withDefaults()
	if err != nil {
		return nil, err
	}
	if down == nil {
		return nil, ErrInvalidConfig
	}
	p := &Pipeline[T]{
		cfg:     c,
		down:    down,
		baseCtx: c.BaseContext,
		queue:   make(chan T, c.QueueCap),
		flushCh: make(chan struct{}, 1),
		closeCh: make(chan struct{}),
	}
	p.wg.Add(1)
	go p.run()
	return p, nil
}

// Submit 提交一条记录。队列满时阻塞直到有空位（对生产者背压）、
// ctx 取消或管道关闭；ctx 为 nil 时用 context.Background。
//
// 并发安全：可被任意多个 goroutine 同时调用。
func (p *Pipeline[T]) Submit(ctx context.Context, item T) error {
	if p.closing.Load() {
		return ErrClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}
	// 关闭后快速拒绝；closeCh 关闭与 closing 置位在 Close 中有序。
	select {
	case <-p.closeCh:
		return ErrClosed
	default:
	}
	select {
	case p.queue <- item:
		p.submitted.Add(1)
		return nil
	case <-p.closeCh:
		return ErrClosed
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Flush 请求立即冲刷当前未满批次。信号是合并的：多次调用在分发协程
// 处理前只会产生一次冲刷效果；当前没有尾批时为空操作。
func (p *Pipeline[T]) Flush() {
	select {
	case p.flushCh <- struct{}{}:
	default:
	}
}

// Close 停止接收新提交，排空队列中残余记录，冲刷最后一个未满批次，
// 并等待分发协程退出。幂等：重复调用返回 nil。
//
// 约定：调用 Close 前生产者应已结束提交（WaitGroup 等待）；与 Close
// 并发的最后几个 Submit 若已进入队列仍会被排空，不会丢条。
func (p *Pipeline[T]) Close() error {
	p.closeOnce.Do(func() {
		p.closing.Store(true)
		close(p.closeCh)
	})
	p.wg.Wait()
	return nil
}

// Stats 返回当前计数快照。
func (p *Pipeline[T]) Stats() Stats {
	return Stats{
		Submitted: p.submitted.Load(),
		Batches:   p.batches.Load(),
		Items:     p.items.Load(),
		Timeouts:  p.timeouts.Load(),
		Errors:    p.errors.Load(),
		Queued:    len(p.queue),
	}
}

// run 是唯一的成批/分发循环。所有批次切片复用同一底层数组，
// 且任何一次 dispatch 得到的长度都 <= cfg.MaxBatch。
func (p *Pipeline[T]) run() {
	defer p.wg.Done()

	batch := make([]T, 0, p.cfg.MaxBatch)

	var timer *time.Timer
	var timerC <-chan time.Time

	stopTimer := func() {
		if timer == nil {
			return
		}
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		timer = nil
		timerC = nil
	}
	armTimer := func() {
		// 定时器只在“当前这批的第一条”到达时启动；后续条目不重置，
		// 批次最大年龄从首条算起，尾批不会被无限延迟。
		if timer != nil {
			return
		}
		timer = time.NewTimer(p.cfg.Linger)
		timerC = timer.C
	}
	flush := func() {
		if len(batch) == 0 {
			stopTimer()
			return
		}
		p.dispatch(batch)
		batch = batch[:0]
		stopTimer()
	}

	for {
		select {
		case item := <-p.queue:
			batch = append(batch, item)
			if len(batch) >= p.cfg.MaxBatch {
				// 达到硬上限：立即成批，绝不超取。
				flush()
			} else {
				armTimer()
			}
		case <-timerC:
			// Linger 到点：冲刷未满尾批（边界不退化）。
			flush()
		case <-p.flushCh:
			// 外部显式冲刷：先把通道中已排队的记录并入本批，
			// 避免冲刷信号先于条目被 select 选中而空刷。
			batch = p.drainAvailable(batch)
			flush()
		case <-p.closeCh:
			// 优雅关闭：非阻塞排空通道内残余，按上限继续成批后退出。
			for {
				batch = p.drainAvailable(batch)
				if len(batch) >= p.cfg.MaxBatch {
					flush()
					continue
				}
				flush()
				return
			}
		}
	}
}

// drainAvailable 非阻塞地把队列中当前可读的条目并入 batch，
// 直到批满（由调用方冲刷）或队列暂时为空。
func (p *Pipeline[T]) drainAvailable(batch []T) []T {
	for len(batch) < p.cfg.MaxBatch {
		select {
		case item := <-p.queue:
			batch = append(batch, item)
		default:
			return batch
		}
	}
	return batch
}

// dispatch 把一个已成形批次交给下游，并施加批超时与错误计数。
func (p *Pipeline[T]) dispatch(batch []T) {
	n := len(batch)
	p.batches.Add(1)
	p.items.Add(int64(n))

	ctx, cancel := context.WithTimeout(p.baseCtx, p.cfg.BatchTimeout)
	err := p.down.Process(ctx, batch)
	cancel()

	if err == nil {
		return
	}
	p.errors.Add(1)
	if IsTimeout(err) {
		p.timeouts.Add(1)
	}
	if p.cfg.OnError != nil {
		p.cfg.OnError(n, err)
	}
}

// IsTimeout 判断错误是否为下游批超时：兼容 context  deadline、
// 本包哨兵 ErrDownstreamTimeout 以及实现了 Timeout() bool 的错误。
func IsTimeout(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	if errors.Is(err, ErrDownstreamTimeout) {
		return true
	}
	var timeoutErr interface{ Timeout() bool }
	if errors.As(err, &timeoutErr) && timeoutErr.Timeout() {
		return true
	}
	return false
}
