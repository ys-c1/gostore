package compat

import "testing"

func TestCompat(t *testing.T) {
	a := Version{Major: 2, Minor: 5}
	b := Version{Major: 2, Minor: 1}
	if !Compatible(a, b) {
		t.Fatal("同主版本应兼容")
	}
	v, ok := Negotiate(a, b)
	if !ok || v.Minor != 1 {
		t.Fatalf("应取低版本：%+v %v", v, ok)
	}
	if Compatible(a, Version{Major: 3, Minor: 1}) {
		t.Fatal("异主版本不应兼容")
	}
	if Compatible(Version{}, b) {
		t.Fatal("非法版本不应兼容")
	}
}
