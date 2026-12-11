package health

import "testing"

func TestGateConsecutiveAndRecovery(t *testing.T) {
	g := NewGate(3, 0)
	if got := g.Observe(1, true); got != StateHealthy {
		t.Fatalf("成功探测应健康：%v", got)
	}
	if got := g.Observe(2, false); got != StateDegraded {
		t.Fatalf("第 1 次失败应降级：%v", got)
	}
	if got := g.Observe(3, false); got != StateDegraded {
		t.Fatalf("第 2 次失败仍应降级：%v", got)
	}
	if got := g.Observe(4, false); got != StateUnhealthy {
		t.Fatalf("第 3 次连续失败应不健康：%v", got)
	}
	if got := g.Observe(5, true); got != StateHealthy {
		t.Fatalf("探测恢复应回到健康：%v", got)
	}
	if g.FailStreak() != 0 {
		t.Fatal("成功后失败计数应清零")
	}
}

func TestGateStaleSnapshot(t *testing.T) {
	g := NewGate(3, 1000)
	g.Observe(0, true)
	if got := g.Snapshot(500); got != StateHealthy {
		t.Fatalf("新鲜采样应健康：%v", got)
	}
	if got := g.Snapshot(1001); got != StateUnhealthy {
		t.Fatalf("超过 maxAge 无新探测应判不健康：%v", got)
	}
}

func TestGateFailClosedWithoutObservations(t *testing.T) {
	g := NewGate(2, 1000)
	if got := g.Snapshot(0); got != StateUnhealthy {
		t.Fatalf("从未探测应 fail-closed：%v", got)
	}
}
