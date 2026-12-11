package split

import "testing"

func TestSplit(t *testing.T) {
	s := Shard{ID: 1, Keys: 200, Limit: 100}
	if !ShouldSplit(s) {
		t.Fatal("超限应分裂")
	}
	a, b := SplitPoint(s)
	if a+b != 200 || a != 100 {
		t.Fatalf("分裂大小不对：%d %d", a, b)
	}
	if ShouldSplit(Shard{Keys: 10, Limit: 100}) {
		t.Fatal("未超限不应分裂")
	}
	if ShouldSplit(Shard{Keys: 10, Limit: 0}) {
		t.Fatal("上限非法不应分裂")
	}
}
