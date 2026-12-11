package leaderlease

import (
	"sync"
	"time"
)

// Clock 是租约判定使用的毫秒时钟。生产用 SystemClock，
// 事故回放/边界测试用可确定性推进的 FakeClock，保证“过期 8 秒”
// 这类时间线可以零等待、可复现地构造。
type Clock interface {
	NowMS() int64
}

// SystemClock 读取进程墙钟（Unix 毫秒）。
type SystemClock struct{}

// NowMS 返回当前 Unix 毫秒时间。
func (SystemClock) NowMS() int64 { return time.Now().UnixMilli() }

// FakeClock 是互斥保护的确定性时钟，可被多个 goroutine 并发读取。
type FakeClock struct {
	mu  sync.Mutex
	now int64
}

// NewFakeClock 以 startMS 为初始时间创建假时钟。
func NewFakeClock(startMS int64) *FakeClock {
	return &FakeClock{now: startMS}
}

// NowMS 返回当前假时间。
func (c *FakeClock) NowMS() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

// Set 直接设置假时间。
func (c *FakeClock) Set(ms int64) {
	c.mu.Lock()
	c.now = ms
	c.mu.Unlock()
}

// Advance 把假时间向前推进 ms 毫秒。
func (c *FakeClock) Advance(ms int64) {
	c.mu.Lock()
	c.now += ms
	c.mu.Unlock()
}
