package crashrec

import "testing"

func TestCrashRec(t *testing.T) {
	es := []Entry{{Index: 1, Committed: true}, {Index: 2, Committed: true}, {Index: 3}, {Index: 4}}
	if Keep(es) != 2 {
		t.Fatalf("保留到最后提交应为 2：%d", Keep(es))
	}
	if TruncateTail(es) != 2 {
		t.Fatalf("应丢 2 条：%d", TruncateTail(es))
	}
	if Keep(nil) != -1 || TruncateTail(nil) != 0 {
		t.Fatal("空日志边界不对")
	}
}
