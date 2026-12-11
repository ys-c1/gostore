package vclock

import "testing"

func TestVclock(t *testing.T) {
	a := Clock{1: 1}
	b := Clock{1: 2, 2: 1}
	if !HappensBefore(a, b) {
		t.Fatal("a 应先于 b")
	}
	if HappensBefore(b, a) {
		t.Fatal("b 不应先于 a")
	}
	m := Merge(a, b)
	if m[1] != 2 || m[2] != 1 {
		t.Fatalf("合并不对：%v", m)
	}
	if HappensBefore(Clock{}, Clock{1: 1}) {
		t.Fatal("空时钟不应有因果关系")
	}
}
