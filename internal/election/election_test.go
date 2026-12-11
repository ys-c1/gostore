package election

import "testing"

func TestElection(t *testing.T) {
	got := Timeout(150, 150, 3)
	if got < 150 || got > 300 {
		t.Fatalf("超时应落在区间内：%d", got)
	}
	if Timeout(0, 10, 1) != 0 {
		t.Fatal("基础值非法应返回 0")
	}
	if term, ok := Split([]int{1, 1}); !ok || term != 1 {
		t.Fatalf("应发现同任期分裂：%d %v", term, ok)
	}
	if _, ok := Split([]int{1, 2}); ok {
		t.Fatal("不应判分裂")
	}
}
