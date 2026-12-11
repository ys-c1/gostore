package migrate

import (
	"context"
	"errors"
	"io"
	"testing"
)

func TestLimiterAccessorsAndSetBurst(t *testing.T) {
	l := NewLimiter(1000, 1000)
	if l.Rate() != 1000 || l.Burst() != 1000 {
		t.Fatalf("初始参数错误 rate=%d burst=%d", l.Rate(), l.Burst())
	}
	// 调小桶容量会把现有令牌也压下来。
	l.SetBurst(100)
	if l.Burst() != 100 {
		t.Fatalf("桶容量应为 100：%d", l.Burst())
	}
	// 负值钳为 0。
	l.SetBurst(-5)
	if l.Burst() != 0 {
		t.Fatalf("负桶容量应钳为 0：%d", l.Burst())
	}
}

func TestLimiterWaitersCount(t *testing.T) {
	// 独立限速器验证 Waiters 计数：阻塞型限速器下等待者可观测，
	// 放开后归零。
	l := NewLimiter(0, 0)
	done := make(chan error, 1)
	go func() { done <- l.WaitN(context.Background(), 100) }()
	waitUntil(t, func() bool { return l.Waiters() >= 1 })
	if l.Waiters() < 1 {
		t.Fatal("应有等待者")
	}
	l.SetRate(1 << 40)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	waitUntil(t, func() bool { return l.Waiters() == 0 })
}

func TestNewLimiterDefaultBurst(t *testing.T) {
	l := NewLimiter(5000, 0)
	if l.Burst() != 5000 {
		t.Fatalf("burst<=0 时应默认取 1 秒令牌量：%d", l.Burst())
	}
}

func TestNewAdaptivePacerClampsInitialRate(t *testing.T) {
	// 初始速率超过天花板时应被钳到天花板。
	l, _ := newFakeLimiter(2_000_000, 2_000_000)
	p := NewAdaptivePacer(l, 50, 1000, 1_000_000)
	if p.Rate() != 1_000_000 || l.Rate() != 1_000_000 {
		t.Fatalf("初始速率应钳到天花板：pacer=%d limiter=%d", p.Rate(), l.Rate())
	}
}

func TestWriteAllShortWrite(t *testing.T) {
	if err := writeAll(&zeroWriter{}, make([]byte, 10)); !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("零写入应报 ErrShortWrite：%v", err)
	}
}

type zeroWriter struct{}

func (zeroWriter) Write(p []byte) (int, error) { return 0, nil }

func TestRunIOContextCheck(t *testing.T) {
	s := NewScheduler()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	called := false
	err := s.Background(ctx, func() error {
		called = true
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("已取消的 ctx 应直接返回：%v", err)
	}
	if called {
		t.Fatal("ctx 取消时不应执行 IO 函数")
	}
}
