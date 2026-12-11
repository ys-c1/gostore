package shardaffinity

import "testing"

func TestAffinity(t *testing.T) {
	if Pick(1, 2, true) != 1 {
		t.Fatal("主节点存活应选主")
	}
	if Pick(1, 2, false) != 2 {
		t.Fatal("主节点故障应回退")
	}
	if !Sticky(1, map[int]bool{1: true}) {
		t.Fatal("存活应保持粘性")
	}
	if Sticky(1, map[int]bool{2: true}) {
		t.Fatal("不存活不应粘性")
	}
}
