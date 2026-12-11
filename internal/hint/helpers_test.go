package hint

import (
	"context"
	"fmt"
	"sync"
	"time"
)

// hKey 生成事故场景的键名。
func hKey(i int) string { return fmt.Sprintf("k-%04d", i) }

// recordingSink 是并发安全的补送目标：记录每批实际收到的提示，支持注入
// 延迟、失败批数与“投递中阻塞”以观测并发中间状态。
type recordingSink struct {
	mu       sync.Mutex
	byTarget map[int][]Hint
	keys     []string
	seen     map[string]int
	calls    int
	fail     int           // 前 fail 次调用返回错误
	delay    time.Duration // 每次投递的人为延迟
	block    chan struct{} // 非 nil 时每次投递先阻塞在此，直到测试放行
	entered  chan struct{} // 非 nil 时每次进入投递时发送信号
}

func newSink() *recordingSink {
	return &recordingSink{byTarget: map[int][]Hint{}, seen: map[string]int{}}
}

// Deliver 实现 DeliverFunc。可变的注入参数在锁内快照，避免测试并发改写
// 时与投递协程竞争。
func (s *recordingSink) Deliver(ctx context.Context, target int, batch []Hint) error {
	s.mu.Lock()
	entered, block, delay := s.entered, s.block, s.delay
	s.mu.Unlock()
	if entered != nil {
		select {
		case entered <- struct{}{}:
		default:
		}
	}
	if block != nil {
		select {
		case <-block:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if delay > 0 {
		select {
		case <-time.After(delay):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	if s.calls <= s.fail {
		return fmt.Errorf("sink: injected failure on call %d", s.calls)
	}
	for _, h := range batch {
		s.byTarget[h.Target] = append(s.byTarget[h.Target], h)
		s.keys = append(s.keys, h.Key)
		s.seen[h.Key]++
	}
	return nil
}

// setBlock 让后续投递阻塞在 b 上；放行后仍然只有第一批被放行，测试可再次
// 替换 b 逐批放行。
func (s *recordingSink) setBlock(b chan struct{}) {
	s.mu.Lock()
	s.block = b
	s.mu.Unlock()
}

func (s *recordingSink) counts(target int) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.byTarget[target])
}

func (s *recordingSink) total() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.keys)
}

func (s *recordingSink) duplicateKeys() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, c := range s.seen {
		if c > 1 {
			n++
		}
	}
	return n
}

func (s *recordingSink) callCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}

// fixedClock 返回固定在 nowMs 的时钟。
func fixedClock(nowMs int) func() time.Time {
	t := time.UnixMilli(int64(nowMs))
	return func() time.Time { return t }
}
