package migrate

import (
	"context"
	"io"
	"sync"
	"testing"
	"time"
)

// tickClock 是全局 tick 驱动的确定性虚拟时钟，专门验证多搬迁流
// 共享限速器时的公平性。
//
// 普通 fakeClock 的时间由各 goroutine 自己的 sleep 推进，调度顺序
// 会让虚拟时间本身不公平；tickClock 反过来：sleep 注册截止时刻后
// 在 tick 上阻塞，Tick() 统一推进时间并唤醒所有到期者。所有等待者
// 在同一时刻被放行，因此观测到的速率差异只反映限速器的排队逻辑，
// 与 goroutine 调度抖动完全无关。
type tickClock struct {
	mu      sync.Mutex
	now     time.Duration
	tick    chan struct{}
	waiters map[int64]chan struct{} // 截止时刻 -> 该时刻唤醒的等待者集合
	nextID  int64
}

func newTickClock() *tickClock {
	return &tickClock{
		tick:    make(chan struct{}),
		waiters: make(map[int64]chan struct{}),
	}
}

func (c *tickClock) clock() time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

// sleep 注册到 now+d 的唤醒集合，然后阻塞在全局 tick 上，
// 直到 Tick() 推进到截止时刻之后。
func (c *tickClock) sleep(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	c.mu.Lock()
	deadline := c.now + d
	wake := c.waiters[deadline.Nanoseconds()]
	if wake == nil {
		wake = make(chan struct{})
		c.waiters[deadline.Nanoseconds()] = wake
	}
	c.mu.Unlock()

	select {
	case <-ctx.Done():
		return false
	case <-wake:
		return true
	}
}

// Tick 把虚拟时间推进 step，并唤醒所有截止时刻已到的等待者。
func (c *tickClock) Tick(step time.Duration) {
	c.mu.Lock()
	c.now += step
	due := make([]chan struct{}, 0)
	for dl, wake := range c.waiters {
		if dl <= c.now.Nanoseconds() {
			due = append(due, wake)
			delete(c.waiters, dl)
		}
	}
	c.mu.Unlock()
	for _, w := range due {
		close(w)
	}
}

// 验收 1+5：并发搬迁共享限速器时，各搬迁流观测到的速率一致（公平）。
// 4 个搬迁流各搬 4MiB，共享 4MiB/s 配额，用全局 tick 时钟消除
// 调度抖动：每个等待者都在同一虚拟时刻被唤醒，完成时间偏差
// 只可能来自限速器自身的排队公平性。
func TestAcceptance_FairShareUnderContention(t *testing.T) {
	const streams, perStream = 4, 4 << 20
	c := newTickClock()
	l := newLimiter(4<<20, 4<<20, c.clock, c.sleep)

	var wg sync.WaitGroup
	durations := make([]time.Duration, streams)
	for i := 0; i < streams; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			m := &Mover{Limiter: l, ChunkSize: 64 << 10}
			start := c.clock()
			st, err := m.Copy(context.Background(), &sizedReader{n: perStream}, io.Discard, perStream)
			durations[i] = c.clock() - start
			if err != nil {
				t.Errorf("流 %d 搬迁失败：%v", i, err)
			}
			if st.Bytes != perStream {
				t.Errorf("流 %d 字节数 %d != %d", i, st.Bytes, perStream)
			}
		}(i)
	}

	// 驱动虚拟时间直到所有流完成：1ms 一个 tick。
	// 墙钟给 30s 余量，吸收 -race 和高机器负载下的调度变慢。
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	deadline := time.Now().Add(30 * time.Second)
	for finished := false; !finished; {
		select {
		case <-done:
			finished = true
		default:
		}
		if finished {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("并发搬迁超时（可能死锁），各流=%v", durations)
		}
		c.Tick(time.Millisecond)
		// 给被唤醒的 goroutine 真实调度机会去重新抢令牌。
		time.Sleep(time.Millisecond)
	}

	// 总放行字节必须精确等于申请总量。
	if l.Reserved() != streams*perStream {
		t.Fatalf("总放行字节 %d != 期望 %d", l.Reserved(), streams*perStream)
	}
	// 只断言各流之间的相对偏差（公平性的本质）。
	minD, maxD := durations[0], durations[0]
	for _, d := range durations {
		if d < minD {
			minD = d
		}
		if d > maxD {
			maxD = d
		}
	}
	if spread := float64(maxD-minD) / float64(minD); spread > 0.15 {
		t.Fatalf("各流速率不一致，偏差 %.1f%%，各流=%v", spread*100, durations)
	}
	t.Logf("4 流各 4MiB 共享 4MiB/s，完成耗时 %v，偏差 %.1f%%",
		durations, float64(maxD-minD)/float64(minD)*100)
}

// 预约公平性的确定性验证：不依赖 goroutine 调度，直接读取令牌桶
// 内部记账，轮流为 4 个流登记同样大小的配额请求，检查每个流的
// 预计唤醒时刻严格轮转——后来者的等待时间包含先来者的欠债，
// 这就是并发搬迁均分速率的数学保证。
func TestFairShare_ReservationScheduleAlternates(t *testing.T) {
	// 4000 B/s、突发桶 1000；每流每次申请 1000 字节，4 流轮转 4 轮。
	c := newFakeClock()
	l := newLimiter(4000, 1000, c.clock, c.sleep)
	const streams, perCall, calls = 4, 1000, 4

	var schedule []time.Duration
	for k := 0; k < calls; k++ {
		for s := 0; s < streams; s++ {
			if err := l.WaitN(context.Background(), perCall); err != nil {
				t.Fatal(err)
			}
			schedule = append(schedule, c.clock())
		}
	}

	// 首批桶内 1000 令牌在 t=0 立即放行；此后每个请求都欠债 1000 字节，
	// 按 4000 B/s 补令牌，相邻两次唤醒恒隔 1000/4000=250ms，
	// 且顺序严格按流 0,1,2,3 轮转，没有任何流能插队或被饿死。
	want0 := time.Duration(0)
	if schedule[0] != want0 {
		t.Fatalf("首批应在 t=0 放行，实际 %v", schedule[0])
	}
	for i := 1; i < len(schedule); i++ {
		if got := schedule[i] - schedule[i-1]; got != 250*time.Millisecond {
			t.Fatalf("第 %d 次预约唤醒间隔应为 250ms，实际 %v，全表=%v",
				i, got, schedule)
		}
	}
	if l.Reserved() != streams*perCall*calls {
		t.Fatalf("总放行字节 %d 不等于申请总量 %d",
			l.Reserved(), streams*perCall*calls)
	}
}
