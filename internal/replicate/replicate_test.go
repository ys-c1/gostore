package replicate

import "testing"

func TestPipeline(t *testing.T) {
	p := Pipeline{InFlight: 3, Max: 5}
	if !p.CanSend() {
		t.Fatal("未满窗口应可发送")
	}
	p.InFlight = 5
	if p.CanSend() {
		t.Fatal("满窗口应背压")
	}
	p.OnAck(9)
	if p.InFlight != 0 {
		t.Fatalf("确认后不应为负：%d", p.InFlight)
	}
	if Lag(10, 4) != 6 {
		t.Fatalf("落后应为 6：%d", Lag(10, 4))
	}
	if Lag(4, 10) != 0 {
		t.Fatal("跟随者超前应为 0")
	}
}
