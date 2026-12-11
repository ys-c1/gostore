package idempotent

import "testing"

func TestIdempotent(t *testing.T) {
	s := New()
	calls := 0
	v, dup := s.Submit("k", func() int { calls++; return 7 })
	if dup || v != 7 || calls != 1 {
		t.Fatalf("首次提交不对：%d %v %d", v, dup, calls)
	}
	v, dup = s.Submit("k", func() int { calls++; return 9 })
	if !dup || v != 7 || calls != 1 {
		t.Fatalf("重复提交应返回首次结果：%d %v %d", v, dup, calls)
	}
	if s.Count() != 1 {
		t.Fatalf("计数应为 1：%d", s.Count())
	}
}
