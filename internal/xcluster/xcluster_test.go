package xcluster

import "testing"

func TestXcluster(t *testing.T) {
	a := Record{Key: "k", Origin: "c1", Clock: 5}
	b := Record{Key: "k", Origin: "c2", Clock: 4}
	if !Prefer(a, b) {
		t.Fatal("时钟大者应保留")
	}
	if Prefer(b, a) {
		t.Fatal("时钟小者不应保留")
	}
	if !SameOrigin(a, Record{Key: "x", Origin: "c1"}) {
		t.Fatal("同源应判同源")
	}
	if SameOrigin(a, b) {
		t.Fatal("异源应判异源")
	}
}
