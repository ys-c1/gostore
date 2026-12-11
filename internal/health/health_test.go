package health

import "testing"

func TestHealth(t *testing.T) {
	ps := []Probe{{OK: true}, {OK: false}, {OK: false}}
	if ConsecutiveFail(ps) != 2 {
		t.Fatalf("连续失败应为 2：%d", ConsecutiveFail(ps))
	}
	if !Unhealthy(ps, 2) {
		t.Fatal("达到阈值应判不健康")
	}
	if Unhealthy(ps, 3) {
		t.Fatal("未达阈值不应判不健康")
	}
	if Unhealthy(ps, 0) {
		t.Fatal("阈值非法不应判")
	}
}
