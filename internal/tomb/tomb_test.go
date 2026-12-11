package tomb

import "testing"

func TestTomb(t *testing.T) {
	a := Record{Key: "k", Version: 2}
	b := Record{Key: "k", Version: 3, Deleted: true}
	if !Merge(a, b).Deleted {
		t.Fatal("版本大者应胜")
	}
	c := Record{Key: "k", Version: 3}
	if !Merge(c, b).Deleted {
		t.Fatal("同版本删除应优先")
	}
	if !Purgeable(b, 13, 10) {
		t.Fatal("过保留期应可清理")
	}
	if Purgeable(c, 13, 10) {
		t.Fatal("非墓碑不应清理")
	}
}
