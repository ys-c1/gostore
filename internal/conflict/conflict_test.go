package conflict

import "testing"

func TestResolve(t *testing.T) {
	a := Version{Key: "k", Value: "a", Clock: 5, Node: 2}
	b := Version{Key: "k", Value: "b", Clock: 6, Node: 1}
	if Resolve(a, b).Value != "b" {
		t.Fatal("时钟大者应胜")
	}
	c := Version{Key: "k", Value: "c", Clock: 6, Node: 3}
	if Resolve(b, c).Node != 1 {
		t.Fatal("同时钟节点小者应胜")
	}
	if !Conflicted(a, Version{Key: "k", Value: "x", Clock: 5}) {
		t.Fatal("同时钟不同值应冲突")
	}
}
