package merge

import "testing"

func TestMerge(t *testing.T) {
	a := Shard{ID: 1, Keys: 10}
	b := Shard{ID: 2, Keys: 20}
	if !ShouldMerge(a, b, 100) {
		t.Fatal("合计未超上限应合并")
	}
	if ShouldMerge(a, b, 20) {
		t.Fatal("合计超上限不应合并")
	}
	if ShouldMerge(a, a, 100) {
		t.Fatal("同一分片不应合并")
	}
	if Result(a, b) != 30 {
		t.Fatalf("合并后应为 30：%d", Result(a, b))
	}
}
