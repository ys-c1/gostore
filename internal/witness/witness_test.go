package witness

import "testing"

func TestWitness(t *testing.T) {
	vs := []Vote{{Node: 1, Granted: true}, {Node: 2, Granted: false}, {Node: 3, Granted: true, Witness: true}}
	if !Enough(vs, 3) {
		t.Fatal("两票应达多数派")
	}
	if Enough(vs, 5) {
		t.Fatal("五节点两票不足")
	}
	if Quorum(0) != 0 {
		t.Fatal("零节点应为 0")
	}
}
