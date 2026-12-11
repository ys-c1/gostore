package logmatch

import "testing"

func TestLogMatch(t *testing.T) {
	log := []Entry{{Index: 1, Term: 1}, {Index: 2, Term: 2}}
	if !Match(log, 1, 1) {
		t.Fatal("应匹配")
	}
	if Match(log, 1, 2) {
		t.Fatal("任期不符不应匹配")
	}
	if Match(log, 9, 1) {
		t.Fatal("缺失索引不应匹配")
	}
	out, cut := Truncate(log, 2)
	if len(out) != 1 || cut != 1 {
		t.Fatalf("截断不对：%v %d", out, cut)
	}
	if LastIndex(nil) != -1 {
		t.Fatal("空日志应为 -1")
	}
}
