package lagmon

import "testing"

func TestLagmon(t *testing.T) {
	ss := []Sample{{LagMs: 10}, {LagMs: 200}, {LagMs: 300}}
	if Breach(ss, 100) != 2 {
		t.Fatalf("超阈值应为 2：%d", Breach(ss, 100))
	}
	if !ShouldAlert(ss, 100, 2) {
		t.Fatal("连续 2 次应告警")
	}
	if ShouldAlert(ss, 100, 3) {
		t.Fatal("未连续 3 次不应告警")
	}
	if ShouldAlert(ss, 100, 0) {
		t.Fatal("阈值为 0 不应告警")
	}
}
