package antientropy

import "testing"

func TestAntientropy(t *testing.T) {
	l := []Range{{0, 100, "a"}, {100, 200, "b"}}
	r := []Range{{0, 100, "a"}, {100, 200, "c"}}
	idx := Differ(l, r)
	if len(idx) != 1 || idx[0] != 1 {
		t.Fatalf("差异区间不对：%v", idx)
	}
	if RepairCost(l, idx) != 100 {
		t.Fatalf("修复代价应为 100：%d", RepairCost(l, idx))
	}
	if len(Differ(nil, r)) != 0 {
		t.Fatal("空输入应无差异")
	}
}
