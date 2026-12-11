// Package replicate 做复制流水线与背压。
//
// 窗口是硬上限：任何时刻在途批次数都不超过 Max，并发下所有
// 观察者看到同一个在途计数。窗口最小为 1，为 1 时严格串行。
package replicate

import (
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

// ErrStopped 表示复制被外部停止。
var ErrStopped = errors.New("replicate: stopped")

// Pipeline 是复制窗口，并发安全。
type Pipeline struct {
	max       int64
	inflight  atomic.Int64
	highWater atomic.Int64
}

// New 创建窗口为 max 的流水线；max < 1 按 1 处理。
func New(max int) *Pipeline {
	if max < 1 {
		max = 1
	}
	return &Pipeline{max: int64(max)}
}

// Max 返回窗口大小。
func (p *Pipeline) Max() int { return int(p.max) }

// InFlight 返回当前在途批次数，恒有 0 <= InFlight() <= Max()。
func (p *Pipeline) InFlight() int { return int(p.inflight.Load()) }

// HighWater 返回在途数的历史峰值，用于核验窗口从未被突破。
func (p *Pipeline) HighWater() int { return int(p.highWater.Load()) }

// TryAcquire 非阻塞占用一个在途槽位，窗口已满返回 false。
func (p *Pipeline) TryAcquire() bool {
	for {
		cur := p.inflight.Load()
		if cur >= p.max {
			return false
		}
		if p.inflight.CompareAndSwap(cur, cur+1) {
			p.bumpHighWater(cur + 1)
			return true
		}
	}
}

// Acquire 占用一个在途槽位，窗口满时等待；stop 关闭时返回 false。
func (p *Pipeline) Acquire(stop <-chan struct{}) bool {
	for !p.TryAcquire() {
		select {
		case <-stop:
			return false
		case <-time.After(time.Millisecond):
		}
	}
	return true
}

// Release 释放一个在途槽位（对应一次确认）；重复确认会被忽略。
func (p *Pipeline) Release() {
	for {
		cur := p.inflight.Load()
		if cur <= 0 {
			return
		}
		if p.inflight.CompareAndSwap(cur, cur-1) {
			return
		}
	}
}

func (p *Pipeline) bumpHighWater(v int64) {
	for {
		cur := p.highWater.Load()
		if v <= cur || p.highWater.CompareAndSwap(cur, v) {
			return
		}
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

// Entry 是一条待复制日志。
type Entry struct {
	Index int
	Data  []byte
}

// Transport 把一批日志发给跟随者；返回 nil 表示整批已被接收。
// 窗口大于 1 时各批并发在途，乱序批的整理由跟随者按匹配索引负责。
type Transport func(batch []Entry) error

// Stats 是复制观测快照。
type Stats struct {
	InFlight   int           // 当前在途批次数
	HighWater  int           // 在途峰值
	Max        int           // 窗口
	Batches    int           // 已发批次数
	Entries    int           // 已确认条数
	MaxLatency time.Duration // 单批最大往返延迟
	AvgLatency time.Duration // 单批平均往返延迟
}

// Replicator 在窗口背压下把领导者日志复制给跟随者。
type Replicator struct {
	pipe      *Pipeline
	batchSize int

	mu      sync.Mutex
	batches int
	entries int
	maxLat  time.Duration
	sumLat  time.Duration
}

// NewReplicator 创建复制器；batchSize < 1 按 1 处理。
func NewReplicator(p *Pipeline, batchSize int) *Replicator {
	if batchSize < 1 {
		batchSize = 1
	}
	return &Replicator{pipe: p, batchSize: batchSize}
}

// SendBatch 在窗口背压下发送一批并记录往返延迟；窗口满时阻塞，
// stop 关闭返回 ErrStopped。延迟只计传输往返，不含背压等待。
func (r *Replicator) SendBatch(batch []Entry, t Transport, stop <-chan struct{}) error {
	if !r.pipe.Acquire(stop) {
		return ErrStopped
	}
	defer r.pipe.Release()
	start := time.Now()
	if err := t(batch); err != nil {
		return err
	}
	r.record(len(batch), time.Since(start))
	return nil
}

// CatchUp 把 leader[from:] 并发追平，并发度不超过窗口
// （窗口为 1 时严格串行、保序）。成功返回 len(leader)；
// 传输出错时停止派发新批并返回错误。
func (r *Replicator) CatchUp(leader []Entry, from int, t Transport) (int, error) {
	if from < 0 {
		from = 0
	}
	if from >= len(leader) {
		return from, nil
	}
	var next atomic.Int64
	next.Store(int64(from))
	stop := make(chan struct{})
	var stopOnce sync.Once
	errCh := make(chan error, 1)
	fail := func(err error) {
		stopOnce.Do(func() {
			errCh <- err
			close(stop)
		})
	}

	var wg sync.WaitGroup
	for w := 0; w < r.pipe.Max(); w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				i := int(next.Add(int64(r.batchSize))) - r.batchSize
				if i >= len(leader) {
					return
				}
				end := i + r.batchSize
				if end > len(leader) {
					end = len(leader)
				}
				if err := r.SendBatch(leader[i:end], t, stop); err != nil {
					fail(err)
					return
				}
			}
		}()
	}
	wg.Wait()
	select {
	case err := <-errCh:
		return int(next.Load()), err
	default:
	}
	return len(leader), nil
}

// Stats 返回当前观测快照。
func (r *Replicator) Stats() Stats {
	r.mu.Lock()
	defer r.mu.Unlock()
	s := Stats{
		InFlight:   r.pipe.InFlight(),
		HighWater:  r.pipe.HighWater(),
		Max:        r.pipe.Max(),
		Batches:    r.batches,
		Entries:    r.entries,
		MaxLatency: r.maxLat,
	}
	if r.batches > 0 {
		s.AvgLatency = r.sumLat / time.Duration(r.batches)
	}
	return s
}

func (r *Replicator) record(n int, d time.Duration) {
	r.mu.Lock()
	r.batches++
	r.entries += n
	r.sumLat += d
	if d > r.maxLat {
		r.maxLat = d
	}
	r.mu.Unlock()
}
