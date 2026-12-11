package reconcile

import (
	"context"
	"sync"
	"time"
)

// Limiter 是并发安全的令牌桶，用逻辑字节数计费，保护在线读写路径。
// 零值不可用，用 NewLimiter 构造；nil 表示不限流。
type Limiter struct {
	mu     sync.Mutex
	rate   float64 // 每秒补充的字节数
	burst  float64
	tokens float64
	last   time.Time
	now    func() time.Time // 测试注入，nil 表示 time.Now
	waited int64            // 已等待的调用次数，用于测试观测
}

// NewLimiter 构造限流器：rate 为每秒字节数，burst 为可瞬时透支的字节数。
func NewLimiter(rate, burst int64) *Limiter {
	if rate <= 0 || burst <= 0 {
		return nil
	}
	return &Limiter{rate: float64(rate), burst: float64(burst), tokens: float64(burst)}
}

func (l *Limiter) clock() time.Time {
	if l.now != nil {
		return l.now()
	}
	return time.Now()
}

func (l *Limiter) refillLocked() {
	if l.last.IsZero() {
		l.last = l.clock()
		return
	}
	now := l.clock()
	el := now.Sub(l.last).Seconds()
	if el <= 0 {
		return
	}
	l.last = now
	l.tokens += el * l.rate
	if l.tokens > l.burst {
		l.tokens = l.burst
	}
}

// TryTake 不阻塞地尝试取走 cost 字节额度。
func (l *Limiter) TryTake(cost int64) bool {
	if cost <= 0 {
		return true
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.refillLocked()
	if l.tokens < float64(cost) {
		return false
	}
	l.tokens -= float64(cost)
	return true
}

// Do 取得 cost 额度后执行 fn；额度超过 burst 时按 burst 分块计费，
// 避免大区间永远得不到执行。未配置限流器或 fn 为空时只计费不执行。
// 上下文取消时返回 ctx.Err()。
func (l *Limiter) Do(ctx context.Context, cost int64, fn func() error) error {
	if l == nil {
		if fn != nil {
			return fn()
		}
		return nil
	}
	if fn == nil {
		fn = func() error { return nil }
	}
	if cost <= 0 {
		cost = 1
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	total := float64(cost)
	for total > 0 {
		chunk := total
		if chunk > l.burst {
			chunk = l.burst
		}
		if err := l.take(ctx, chunk); err != nil {
			return err
		}
		total -= chunk
	}
	return fn()
}

func (l *Limiter) take(ctx context.Context, need float64) error {
	for {
		l.mu.Lock()
		l.refillLocked()
		if l.tokens >= need {
			l.tokens -= need
			l.mu.Unlock()
			return nil
		}
		deficit := need - l.tokens
		waitSec := deficit / l.rate
		// 至少睡 1ms，避免空转；上限单次 100ms，便于及时响应取消。
		wait := time.Duration(waitSec * float64(time.Second))
		if wait < time.Millisecond {
			wait = time.Millisecond
		}
		if wait > 100*time.Millisecond {
			wait = 100 * time.Millisecond
		}
		l.waited++
		l.mu.Unlock()

		t := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			t.Stop()
			return ctx.Err()
		case <-t.C:
		}
	}
}

// Waits 返回因额度不足而休眠过的次数，用于断言限流确实生效。
func (l *Limiter) Waits() int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.waited
}
