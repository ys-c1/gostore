package migrate

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

func TestSchedulerBackgroundWaitsForForeground(t *testing.T) {
	s := NewScheduler()
	ctx := context.Background()

	fgEntered := make(chan struct{})
	fgReleased := make(chan struct{})
	go func() {
		_ = s.Foreground(ctx, func() error {
			close(fgEntered) // 此时 FGPending 已在入闸时自增
			<-fgReleased     // 模拟前台 IO 在途
			return nil
		})
	}()
	<-fgEntered
	// 等入闸计数对外可见后再启动后台，消除调度竞态。
	waitUntil(t, func() bool { return s.FGPending() == 1 })

	bgDone := make(chan error, 1)
	go func() {
		bgDone <- s.Background(ctx, func() error { return nil })
	}()

	// 前台在途期间，后台必须被挡住。
	time.Sleep(30 * time.Millisecond)
	select {
	case <-bgDone:
		t.Fatal("前台 IO 在途时后台不应被放行")
	default:
	}
	if w := s.BGWaiting(); w != 1 {
		t.Fatalf("应有 1 个后台等待者：%d", w)
	}

	close(fgReleased)
	select {
	case err := <-bgDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("前台完成后后台应被放行")
	}
	if s.BGAdmitted() != 1 || s.FGAdmitted() != 1 {
		t.Fatalf("准入计数错误 fg=%d bg=%d", s.FGAdmitted(), s.BGAdmitted())
	}
	if s.BGStalled() == 0 {
		t.Fatal("后台被挡应计入 BGStalled")
	}
}

func TestSchedulerSerializesWhenForegroundBursts(t *testing.T) {
	// 确定性验证：把一个前台 IO 固定在途，5 个后台任务必须全部排队；
	// 前台释放后，后台才被逐个准入。不依赖 goroutine 启动时序。
	s := NewScheduler()
	ctx := context.Background()
	const bgN = 5

	entered := make(chan struct{})
	release := make(chan struct{})
	go func() {
		_ = s.Foreground(ctx, func() error {
			close(entered)
			<-release
			return nil
		})
	}()
	<-entered
	waitUntil(t, func() bool { return s.FGPending() == 1 })

	var wg sync.WaitGroup
	for i := 0; i < bgN; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = s.Background(ctx, func() error { return nil })
		}()
	}
	// 前台在途期间，5 个后台必须全部处于等待且零准入。
	waitUntil(t, func() bool { return s.BGWaiting() == bgN })
	if got := s.BGAdmitted(); got != 0 {
		t.Fatalf("前台在途时不应准入后台：%d", got)
	}

	close(release)
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("前台释放后后台未完成")
	}
	if got := s.BGAdmitted(); got != bgN {
		t.Fatalf("%d 个后台都应被准入：%d", bgN, got)
	}
	if s.BGStalled() == 0 {
		t.Fatal("后台被挡应计入 BGStalled")
	}
}

// waitUntil 轮询条件直到成立或超时，消除 goroutine 调度竞态。
func waitUntil(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("等待条件超时未成立")
}

func TestSchedulerContextCancel(t *testing.T) {
	s := NewScheduler()
	ctx, cancel := context.WithCancel(context.Background())

	hold := make(chan struct{})
	entered := make(chan struct{})
	go func() {
		_ = s.Foreground(context.Background(), func() error {
			close(entered)
			<-hold
			return nil
		})
	}()
	<-entered
	// 确保入闸计数对外可见后再发起后台请求。
	waitUntil(t, func() bool { return s.FGPending() == 1 })

	cancel()
	err := s.Background(ctx, func() error { return nil })
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("取消后应返回 Canceled：%v", err)
	}
	close(hold)
}

func TestSchedulerIOErrorPropagates(t *testing.T) {
	s := NewScheduler()
	want := errors.New("disk error")
	err := s.Foreground(context.Background(), func() error { return want })
	if !errors.Is(err, want) {
		t.Fatalf("IO 错误应透传：%v", err)
	}
}
