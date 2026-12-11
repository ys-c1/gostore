package crossdc

import "testing"

func TestCrossdc(t *testing.T) {
	s := Stat{LagMs: 800, Pending: 5000}
	if Healthy(s, 1000, 10000) != true {
		t.Fatal("阈值内应健康")
	}
	if Healthy(s, 500, 10000) {
		t.Fatal("滞后超限不健康")
	}
	if Catchup(s, 1000) != 5 {
		t.Fatalf("追平应为 5 秒：%d", Catchup(s, 1000))
	}
	if Catchup(Stat{}, 0) != 0 {
		t.Fatal("边界应返回 0")
	}
}
