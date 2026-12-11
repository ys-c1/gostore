package migrate

import (
	"context"
	"runtime"
	"sync"
	"testing"
	"time"
)

// fakeClock 是测试用的虚拟时钟与等待器：sleep 只推进虚拟时间，
// 不占用真实墙钟，因此限速行为完全确定、不会 flaky。
// 每次 sleep 主动让出调度器，模拟真实等待时的 goroutine 切换，
// 避免多 goroutine 用例里单个忙循环饿死同伴。
type fakeClock struct {
	mu  sync.Mutex
	now time.Duration
}

func newFakeClock() *fakeClock { return &fakeClock{} }

func (c *fakeClock) clock() time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

// sleep 把虚拟时间向前拨 d，并尊重 ctx 取消。
func (c *fakeClock) sleep(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	c.mu.Lock()
	c.now += d
	c.mu.Unlock()
	runtime.Gosched()
	return ctx.Err() == nil
}

func newFakeLimiter(rate, burst int64) (*Limiter, *fakeClock) {
	c := newFakeClock()
	return newLimiter(rate, burst, c.clock, c.sleep), c
}

func TestLimiterBasicRate(t *testing.T) {
	// 1000 字节/秒，桶容量 100，搬 1000 字节应恰好花 0.9 秒虚拟时间
	// （首批 100 字节立即放行，其余 900 按速率补充）。
	l, c := newFakeLimiter(1000, 100)
	ctx := context.Background()
	start := c.clock()
	if err := l.WaitN(ctx, 1000); err != nil {
		t.Fatal(err)
	}
	got := c.clock() - start
	want := 900 * time.Millisecond
	if got != want {
		t.Fatalf("限速耗时应为 %v，实际 %v", want, got)
	}
	if l.Reserved() != 1000 {
		t.Fatalf("放行字节应为 1000：%d", l.Reserved())
	}
	if l.Waits() == 0 {
		t.Fatal("令牌不足时应发生等待")
	}
}

func TestLimiterBurstThenSteady(t *testing.T) {
	// 桶满时首批立即放行，不应等待。
	l, c := newFakeLimiter(1000, 500)
	if err := l.WaitN(context.Background(), 500); err != nil {
		t.Fatal(err)
	}
	if c.clock() != 0 {
		t.Fatalf("桶内令牌足够时不应等待，虚拟时间=%v", c.clock())
	}
	// 再要 100 字节，需要等 0.1 秒补令牌。
	if err := l.WaitN(context.Background(), 100); err != nil {
		t.Fatal(err)
	}
	if c.clock() != 100*time.Millisecond {
		t.Fatalf("应等待 100ms，实际 %v", c.clock())
	}
}

func TestLimiterZeroNNeverBlocks(t *testing.T) {
	// 完全阻塞的限速器，n<=0 也必须立即返回。
	l, _ := newFakeLimiter(0, 0)
	ctx := context.Background()
	done := make(chan error, 2)
	go func() { done <- l.WaitN(ctx, 0) }()
	go func() { done <- l.WaitN(ctx, -5) }()
	for i := 0; i < 2; i++ {
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("零字节请求不应报错：%v", err)
			}
		case <-time.After(time.Second):
			t.Fatal("零字节请求被阻塞，零数据边界退化")
		}
	}
}

func TestLimiterBlockedThenReopen(t *testing.T) {
	c := newFakeClock()
	l := newLimiter(0, 0, c.clock, c.sleep)
	ctx := context.Background()

	got := make(chan error, 1)
	go func() { got <- l.WaitN(ctx, 100) }()
	// 等待者应进入阻塞复查循环且没有放行任何字节。
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) && l.Blocks() == 0 {
		time.Sleep(time.Millisecond)
	}
	if l.Blocks() == 0 {
		t.Fatal("rate=0 时等待者应进入阻塞循环")
	}
	if l.Reserved() != 0 {
		t.Fatalf("阻塞期间不应放行字节：%d", l.Reserved())
	}
	l.SetRate(1000)
	select {
	case err := <-got:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("放开速率后等待者应被唤醒")
	}
	if l.Reserved() != 100 {
		t.Fatalf("放开后应放行 100 字节：%d", l.Reserved())
	}
}

func TestLimiterSetRateMidflight(t *testing.T) {
	l, c := newFakeLimiter(1000, 0) // burst 默认 1000
	// 先欠 1000 字节的债：等待 0 虚拟时间（初始桶满）后清零。
	if err := l.WaitN(context.Background(), 1000); err != nil {
		t.Fatal(err)
	}
	// 降到 100 字节/秒，再要 500 字节需要 5 秒。
	l.SetRate(100)
	start := c.clock()
	if err := l.WaitN(context.Background(), 500); err != nil {
		t.Fatal(err)
	}
	if d := c.clock() - start; d != 5*time.Second {
		t.Fatalf("降速后应等待 5s，实际 %v", d)
	}
}

func TestLimiterContextCancel(t *testing.T) {
	l, _ := newFakeLimiter(1, 1)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := l.WaitN(ctx, 100); err != context.Canceled {
		t.Fatalf("ctx 取消应返回 Canceled，实际 %v", err)
	}
}

func TestLimiterSubnanosecondWaitNoBusyLoop(t *testing.T) {
	// 回归：极高速率下缺口等待可能被 Duration 截断为 0，
	// 若不强制最小等待，时钟不推进就会陷入忙循环。
	// 用真实时钟 + 真实 sleep，验证能在合理时间内完成而不是卡死。
	l := NewLimiter(1<<40, 1) // 桶只有 1 字节，速率极高
	ctx := context.Background()
	done := make(chan error, 1)
	go func() { done <- l.WaitN(ctx, 4096) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("亚纳秒等待触发忙循环，未在 2s 内完成")
	}
}

func TestUnlimited(t *testing.T) {
	l := NewUnlimited()
	ctx := context.Background()
	if err := l.WaitN(ctx, 1<<40); err != nil {
		t.Fatal(err)
	}
	if l.Reserved() != 1<<40 {
		t.Fatalf("不限速也应统计放行字节：%d", l.Reserved())
	}
	if l.Waits() != 0 {
		t.Fatal("不限速不应等待")
	}
}

func TestLimiterRealTimeRate(t *testing.T) {
	// 真实时钟冒烟测试：64KB/s 配额、桶容量仅 16KB，搬 64KB 应耗时约 0.75s。
	l := NewLimiter(64<<10, 16<<10)
	ctx := context.Background()
	start := time.Now()
	if err := l.WaitN(ctx, 64<<10); err != nil {
		t.Fatal(err)
	}
	d := time.Since(start)
	if d < 500*time.Millisecond || d > 2*time.Second {
		t.Fatalf("真实限速耗时异常：%v", d)
	}
}
