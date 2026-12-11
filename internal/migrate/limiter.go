// Package migrate 做节点间数据搬迁：速率限制、前台 IO 优先、
// 字节数与校验和核对，并保证并发搬迁公平、零数据边界不退化。
package migrate

import (
	"context"
	"sync"
	"time"
)

// Clock 是可注入的时钟，返回从某个固定起点经过的时间。
type Clock func() time.Duration

// Sleeper 是可注入的等待函数，返回 false 表示 ctx 已取消。
type Sleeper func(ctx context.Context, d time.Duration) bool

func realClock() time.Duration { return time.Duration(time.Now().UnixNano()) }

func realSleep(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// blockedPoll 是速率被置为 0（完全阻塞）时的复查周期。
const blockedPoll = 100 * time.Millisecond

// Limiter 是字节级令牌桶限速器，单位为字节/秒。
//
// 令牌按 rate 匀速补充、桶容量为 burst。令牌不足时采用“预约”模型：
// 立即把令牌扣成负数并按缺口计算唤醒时间，后来者看到的缺口天然包含
// 前者的欠债，因此多个并发搬迁共享一个 Limiter 时按到达顺序排队，
// 均分速率、互不饿死。rate<=0 表示完全阻塞（等待配额放开），
// 但 n<=0 的请求永远立即返回，不占用任何配额。
type Limiter struct {
	mu     sync.Mutex
	rate   int64
	burst  int64
	tokens float64
	last   time.Duration

	clock Clock
	sleep Sleeper

	unlimited bool

	reserved int64 // 累计放行字节
	waits    int64 // 累计发生等待的次数
	blocks   int64 // rate=0 阻塞期间的复查次数
	waiters  int   // 当前等待者数量
}

func newLimiter(rate, burst int64, c Clock, s Sleeper) *Limiter {
	if rate > 0 && burst <= 0 {
		burst = rate // 默认桶容量为 1 秒的令牌量
	}
	if burst < 0 {
		burst = 0
	}
	return &Limiter{
		rate:   rate,
		burst:  burst,
		tokens: float64(burst), // 启动时桶是满的，允许一次初始突发
		clock:  c,
		sleep:  s,
	}
}

// NewLimiter 创建限速器，rate 单位字节/秒；rate<=0 表示完全阻塞。
// burst<=0 时默认取 1 秒的令牌量。
func NewLimiter(rateBytesPerSec, burst int64) *Limiter {
	return newLimiter(rateBytesPerSec, burst, realClock, realSleep)
}

// NewUnlimited 创建不限速的限速器。
func NewUnlimited() *Limiter {
	l := newLimiter(0, 0, realClock, realSleep)
	l.unlimited = true
	return l
}

// WaitN 阻塞直到取得 n 个字节的搬迁配额。n<=0 立即返回，
// 即使限速器处于阻塞状态也不等待——没有数据要搬时不得被卡住。
func (l *Limiter) WaitN(ctx context.Context, n int64) error {
	if n <= 0 {
		return ctx.Err()
	}
	l.mu.Lock()
	if l.unlimited {
		l.reserved += n
		l.mu.Unlock()
		return nil
	}
	l.waiters++
	defer func() {
		l.mu.Lock()
		l.waiters--
		l.mu.Unlock()
	}()
	for {
		if err := ctx.Err(); err != nil {
			l.mu.Unlock()
			return err
		}
		now := l.clock()
		l.refill(now)

		if l.rate <= 0 {
			// 完全阻塞：周期性复查，SetRate 放开后至多 blockedPoll 恢复。
			l.blocks++
			l.mu.Unlock()
			if !l.sleep(ctx, blockedPoll) {
				return ctx.Err()
			}
			l.mu.Lock()
			continue
		}
		if l.tokens >= float64(n) {
			l.tokens -= float64(n)
			l.last = now
			l.reserved += n
			l.mu.Unlock()
			return nil
		}
		// 预约模型：令牌不足时先扣成欠债，睡足缺口对应的时间后
		// 直接消费返回。欠债保留在 tokens 里，后续请求 refill 补到的
		// 令牌先还债，因此后来者的等待时间天然包含前者的欠债，
		// 多个并发搬迁按到达顺序排队、均分速率、互不饿死。
		short := float64(n) - l.tokens
		wait := time.Duration(short / float64(l.rate) * float64(time.Second))
		// 极高速率下缺口可能小于 1ns，Duration 截断为 0；此时必须保证
		// 至少睡一个时间单位，否则时钟不推进、refill 不补令牌，陷入忙循环。
		if wait <= 0 {
			wait = time.Nanosecond
		}
		l.tokens -= float64(n)
		l.last = now
		l.waits++
		l.reserved += n
		l.mu.Unlock()
		if !l.sleep(ctx, wait) {
			// 取消时欠债保留：已经预约的配额不会被后来者偷走。
			return ctx.Err()
		}
		return nil
	}
}

// refill 按经过时间补充令牌，封顶到桶容量。
func (l *Limiter) refill(now time.Duration) {
	elapsed := now - l.last
	if elapsed <= 0 {
		return
	}
	l.last = now
	if l.rate <= 0 {
		return
	}
	l.tokens += float64(l.rate) * elapsed.Seconds()
	if cap := float64(l.burst); l.tokens > cap {
		l.tokens = cap
	}
}

// SetRate 动态调整速率（字节/秒）。已有的预约欠债保留，
// 因此调小速率会立即生效，不会先放走一批欠账。
func (l *Limiter) SetRate(rate int64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.clock()
	l.refill(now)
	if rate > 0 && l.burst <= 0 {
		l.burst = rate
	}
	l.rate = rate
}

// SetBurst 调整桶容量；不会凭空补充令牌。
func (l *Limiter) SetBurst(burst int64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if burst < 0 {
		burst = 0
	}
	l.burst = burst
	if l.tokens > float64(burst) {
		l.tokens = float64(burst)
	}
}

// Rate 返回当前速率（字节/秒），0 表示阻塞。
func (l *Limiter) Rate() int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.rate
}

// Burst 返回桶容量。
func (l *Limiter) Burst() int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.burst
}

// Reserved 返回累计放行的字节数。
func (l *Limiter) Reserved() int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.reserved
}

// Waits 返回累计等待次数。
func (l *Limiter) Waits() int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.waits
}

// Blocks 返回 rate=0 阻塞期间的累计复查次数。
func (l *Limiter) Blocks() int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.blocks
}

// Waiters 返回当前等待者数量。
func (l *Limiter) Waiters() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.waiters
}
