package quorum

import "testing"

func TestQuorum(t *testing.T) {
	if !Valid(Config{Nodes: 5, W: 3, R: 3}) {
		t.Fatal("3+3>5 应有效")
	}
	if Valid(Config{Nodes: 5, W: 2, R: 2}) {
		t.Fatal("2+2<=5 不应有效")
	}
	if Valid(Config{Nodes: 0, W: 1, R: 1}) {
		t.Fatal("零节点不应有效")
	}
	if Quorum(5) != 3 {
		t.Fatalf("多数派应为 3：%d", Quorum(5))
	}
}
