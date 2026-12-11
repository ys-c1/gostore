package snapshot

import "testing"

func TestSnapshot(t *testing.T) {
	m := Meta{Index: 100, Bytes: 5000}
	if n := Chunks(m, 1024); n != 5 {
		t.Fatalf("应切 5 块：%d", n)
	}
	if !Accept(Meta{Index: 50}, m) {
		t.Fatal("更新应接受")
	}
	if Accept(Meta{Index: 150}, m) {
		t.Fatal("更旧不应接受")
	}
	if Installable(4, 5) || !Installable(5, 5) {
		t.Fatal("完整性判断不对")
	}
}
