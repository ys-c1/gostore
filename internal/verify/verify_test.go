package verify

import "testing"

func TestVerify(t *testing.T) {
	bs := []Block{{ID: 1, Sum: 1, Now: 1}, {ID: 2, Sum: 2, Now: 3}}
	got := Corrupt(bs)
	if len(got) != 1 || got[0] != 2 {
		t.Fatalf("损坏块不对：%v", got)
	}
	if !Silent(bs[1], false) {
		t.Fatal("未报错应判静默损坏")
	}
	if Silent(bs[1], true) {
		t.Fatal("已报错不算静默")
	}
}
