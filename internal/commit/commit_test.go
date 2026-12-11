package commit

import "testing"

func TestCommit(t *testing.T) {
	es := []Entry{{Index: 1, OnDisk: true}, {Index: 2}, {Index: 3, OnDisk: true}}
	if got := MatchIndex(es, 2); got != 3 {
		t.Fatalf("多数派索引应为 3：%d", got)
	}
	if MatchIndex(es[:1], 3) != -1 {
		t.Fatal("不足多数派应返回 -1")
	}
	if !CanCommit(3, 2, true) {
		t.Fatal("应可提交")
	}
	if CanCommit(3, 2, false) {
		t.Fatal("任期不符不应提交")
	}
}
