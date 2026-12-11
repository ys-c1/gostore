package readonly

import "testing"

func TestReadonly(t *testing.T) {
	rs := []Replica{{ID: 1, LagMs: 50}, {ID: 2, ReadOnly: true, LagMs: 50}}
	if i := Pick(rs, 100); i != 1 {
		t.Fatalf("应选只读副本：%d", i)
	}
	if Pick(rs, 10) != -1 {
		t.Fatal("滞后超限应无可用")
	}
	if Serve(rs[1], 0) {
		t.Fatal("阈值非法不应服务")
	}
}
