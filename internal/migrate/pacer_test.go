package migrate

import "testing"

func TestAdaptivePacerCutsOnLatency(t *testing.T) {
	l, _ := newFakeLimiter(1_000_000, 1_000_000)
	p := NewAdaptivePacer(l, 50, 100_000, 1_000_000)
	if p.Rate() != 1_000_000 {
		t.Fatalf("初始速率应为 1MB/s：%d", p.Rate())
	}
	// 延迟 900ms（事故现场）应立即降一档到 75%。
	r := p.Observe(900)
	if r != 750_000 {
		t.Fatalf("超目标应降到 750KB/s：%d", r)
	}
	if l.Rate() != 750_000 {
		t.Fatalf("降速应立即下发给限速器：%d", l.Rate())
	}
	// 继续超标，直到地板。
	for i := 0; i < 10; i++ {
		p.Observe(100)
	}
	if p.Rate() != 100_000 {
		t.Fatalf("应降到地板 100KB/s：%d", p.Rate())
	}
}

func TestAdaptivePacerRecoversSlowly(t *testing.T) {
	l, _ := newFakeLimiter(1_000_000, 1_000_000)
	p := NewAdaptivePacer(l, 50, 0, 1_000_000)
	p.Observe(900) // 降到 750K
	base := p.Rate()

	// 目标 50ms，健康线为 40ms。单次健康样本不恢复。
	p.Observe(20)
	if p.Rate() != base {
		t.Fatal("单次健康样本不应恢复，升速要比降速慢")
	}
	// 连续 10 次健康才升一档 10%。
	for i := 1; i < 10; i++ {
		p.Observe(20)
	}
	want := base * 110 / 100
	if p.Rate() != want {
		t.Fatalf("连续健康后应升到 %d：%d", want, p.Rate())
	}
}

func TestAdaptivePacerNoJitterNearTarget(t *testing.T) {
	l, _ := newFakeLimiter(1_000_000, 1_000_000)
	p := NewAdaptivePacer(l, 50, 0, 1_000_000)
	// 45ms 在目标内但高于 80% 余量线：既不升也不降。
	for i := 0; i < 50; i++ {
		p.Observe(45)
	}
	if p.Rate() != 1_000_000 {
		t.Fatalf("目标线附近不应抖动调速：%d", p.Rate())
	}
	// 一次超标立即打破平静。
	p.Observe(51)
	if p.Rate() == 1_000_000 {
		t.Fatal("超标应立即降速")
	}
}

func TestAdaptivePacerCanPause(t *testing.T) {
	// 地板为 0 时，持续超标最终应完全暂停搬迁。
	// 初始速率取小值，保证有限轮次内收敛到 0（几何衰减到低位后逐 1 递减）。
	l, _ := newFakeLimiter(100, 100)
	p := NewAdaptivePacer(l, 10, 0, 100)
	for i := 0; i < 40; i++ {
		p.Observe(100)
	}
	if p.Rate() != 0 {
		t.Fatalf("地板为 0 时应能暂停：%d", p.Rate())
	}
	if l.Rate() != 0 {
		t.Fatalf("暂停应下发到限速器：%d", l.Rate())
	}
}
