package gcgrace

import "testing"

func TestGcGrace(t *testing.T) {
	tb := Tomb{Key: "k", AtMs: 0, SeenBy: map[int]bool{1: true, 2: true}}
	if !Safe(tb, 2) {
		t.Fatal("全部见过应可清理")
	}
	if Safe(tb, 3) {
		t.Fatal("未全部见过不应清理")
	}
	if Safe(tb, 0) {
		t.Fatal("副本数非法不应清理")
	}
	if GraceLeft(tb, 50, 100) != 50 {
		t.Fatalf("剩余宽限应为 50：%d", GraceLeft(tb, 50, 100))
	}
}
