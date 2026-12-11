package shard

import "testing"

func TestShard(t *testing.T) {
	a, ok := Assign(10, 3)
	if !ok || Skew(a) > 1 {
		t.Fatalf("分配不均：%v", a)
	}
	if n := Moved([]int{5, 5}, []int{4, 4}); n != 2 {
		t.Fatalf("搬迁应为 2：%d", n)
	}
	if _, ok := Assign(1, 0); ok {
		t.Fatal("零节点应返回 false")
	}
}
