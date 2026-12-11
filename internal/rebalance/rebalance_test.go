package rebalance

import "testing"

func TestRebalance(t *testing.T) {
	if Plan(3, 10) != 7 {
		t.Fatalf("应迁 7 个：%d", Plan(3, 10))
	}
	if Plan(10, 3) != 0 {
		t.Fatal("目标更小应为 0")
	}
	if !Throttled(200, 100) {
		t.Fatal("超速应限速")
	}
	if Throttled(50, 100) {
		t.Fatal("未超速不应限速")
	}
}
