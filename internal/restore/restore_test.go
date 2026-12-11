package restore

import "testing"

func TestRestore(t *testing.T) {
	ps := []Point{{Seq: 1, Intact: true}, {Seq: 5, Intact: false}, {Seq: 3, Intact: true}}
	if i := Pick(ps); i != 2 {
		t.Fatalf("应选最新完整点：%d", i)
	}
	if Pick([]Point{{Seq: 1, Intact: false}}) != -1 {
		t.Fatal("无完整点应返回 -1")
	}
	if !NeedsFull(ps, false) {
		t.Fatal("没有全量基线应需要全量")
	}
	if NeedsFull(ps, true) {
		t.Fatal("有全量基线不应需要")
	}
}
