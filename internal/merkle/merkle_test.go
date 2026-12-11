package merkle

import "testing"

func TestMerkle(t *testing.T) {
	a := []Range{{0, 10, "x"}, {10, 20, "y"}}
	b := []Range{{0, 10, "x"}, {10, 20, "z"}}
	idx := Diff(a, b)
	if len(idx) != 1 || idx[0] != 1 {
		t.Fatalf("差异区间不对：%v", idx)
	}
	if Bytes(a, idx) != 10 {
		t.Fatalf("差异字节应为 10：%d", Bytes(a, idx))
	}
	if len(Diff(nil, b)) != 0 {
		t.Fatal("空输入应无差异")
	}
}
