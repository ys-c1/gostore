package route

import "testing"

func TestRoute(t *testing.T) {
	if Owner("k", 0) != -1 {
		t.Fatal("零节点应返回 -1")
	}
	o := Owner("k", 3)
	if o < 0 || o > 2 {
		t.Fatalf("归属越界：%d", o)
	}
	if Owner("k", 3) != o {
		t.Fatal("归属应稳定")
	}
	if Moved("k", 0, 3) {
		t.Fatal("非法节点数不应判迁移")
	}
}
