package hint

import "testing"

func TestHint(t *testing.T) {
	h := Hint{Key: "k", Target: 2, AtMs: 0}
	if Expired(h, 50, 100) {
		t.Fatal("未到时限不应过期")
	}
	if !Expired(h, 100, 100) {
		t.Fatal("到时限应过期")
	}
	hs := []Hint{h, {Key: "x", AtMs: 90}}
	if Pending(hs, 50, 100) != 2 {
		t.Fatalf("未过期应为 2：%d", Pending(hs, 50, 100))
	}
	if !Expired(h, 0, 0) {
		t.Fatal("ttl 非法应判过期")
	}
}
