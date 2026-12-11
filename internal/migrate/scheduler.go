package migrate

import (
	"context"
	"sync"
)

// Scheduler 是前台优先的 IO 闸门：同一存储设备上，只要还有
// 前台（在线请求）IO 在排队或在途，搬迁的后台 IO 就被挡在外面。
//
// 闸门本身不执行 IO，只负责“准入”。它不能抢占已经下发到设备的
// 请求，因此后台 IO 必须切成小块（见 Mover 的 ChunkSize），
// 前台等待上界约为一个后台块的设备服务时间；块越小尾延迟越稳。
type Scheduler struct {
	mu   sync.Mutex
	cond *sync.Cond

	fgPending int // 等待与在途的前台 IO 数
	bgWaiting int // 被挡住的后台 IO 数

	fgAdmitted int64 // 累计放入的前台 IO
	bgAdmitted int64 // 累计放入的后台 IO
	bgStalled  int64 // 后台 IO 被挡次数
}

// NewScheduler 创建 IO 闸门。
func NewScheduler() *Scheduler {
	s := &Scheduler{}
	s.cond = sync.NewCond(&s.mu)
	return s
}

// Foreground 以最高优先级执行一次前台 IO。入闸即计数，
// 唤醒等待的后台任务让其重新检查；执行期间所有后台准入都被拒绝。
func (s *Scheduler) Foreground(ctx context.Context, fn func() error) error {
	s.mu.Lock()
	s.fgPending++
	s.fgAdmitted++
	s.cond.Broadcast()
	s.mu.Unlock()

	err := runIO(ctx, fn)

	s.mu.Lock()
	s.fgPending--
	if s.fgPending == 0 {
		// 前台清空，放行所有在等的后台任务（它们仍需逐个重新抢闸）。
		s.cond.Broadcast()
	}
	s.mu.Unlock()
	return err
}

// Background 以后台优先级执行一次搬迁 IO：有任何前台 IO 在时等待，
// 设备空闲才放入；执行期间新到的前台 IO 会排在它之后，
// 这就是尾延迟上界等于一个后台块服务时间的原因。
func (s *Scheduler) Background(ctx context.Context, fn func() error) error {
	s.mu.Lock()
	stalled := false
	for s.fgPending > 0 {
		if !stalled {
			s.bgStalled++
			stalled = true
		}
		s.bgWaiting++
		// ctx 取消需要异步唤醒，否则会永久睡在 cond 上。
		stop := context.AfterFunc(ctx, s.cond.Broadcast)
		s.cond.Wait()
		stop()
		s.bgWaiting--
		if ctx.Err() != nil {
			s.mu.Unlock()
			return ctx.Err()
		}
	}
	s.bgAdmitted++
	s.mu.Unlock()

	return runIO(ctx, fn)
}

func runIO(ctx context.Context, fn func() error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return fn()
}

// FGPending 返回当前前台 IO 数。
func (s *Scheduler) FGPending() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.fgPending
}

// BGWaiting 返回当前被挡住的后台 IO 数。
func (s *Scheduler) BGWaiting() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.bgWaiting
}

// FGAdmitted 返回累计放入的前台 IO 数。
func (s *Scheduler) FGAdmitted() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.fgAdmitted
}

// BGAdmitted 返回累计放入的后台 IO 数。
func (s *Scheduler) BGAdmitted() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.bgAdmitted
}

// BGStalled 返回后台 IO 被挡次数。
func (s *Scheduler) BGStalled() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.bgStalled
}
