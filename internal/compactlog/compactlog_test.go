package compactlog

import "testing"

func TestCompact(t *testing.T) {
	es := []Entry{{1, "a", false}, {2, "b", false}, {3, "a", false}}
	if n := Compact(es); n != 2 {
		t.Fatalf("保留应为 2：%d", n)
	}
	if SafeIndex(es) != 0 {
		t.Fatalf("最小索引为 1 时应返回 0：%d", SafeIndex(es))
	}
	if SafeIndex(nil) != 0 {
		t.Fatal("空日志应返回 0")
	}
}
