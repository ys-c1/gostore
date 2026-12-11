package oplog

import "testing"

func TestOplog(t *testing.T) {
	rs := []Rec{{Seq: 1}, {Seq: 2}, {Seq: 2}}
	if Gap(rs) != 2 {
		t.Fatalf("应在第 3 条发现断号：%d", Gap(rs))
	}
	if Replayable(rs) != 2 {
		t.Fatalf("可回放应为 2：%d", Replayable(rs))
	}
	if Gap([]Rec{{Seq: 1}, {Seq: 2}}) != -1 {
		t.Fatal("连续不应有空洞")
	}
	if Replayable(nil) != 0 {
		t.Fatal("空日志应为 0")
	}
}
