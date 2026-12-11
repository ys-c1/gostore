package leaderlease

import "testing"

func TestLease(t *testing.T) {
	l := Renew(1000, 500)
	if !l.Valid(1200) {
		t.Fatal("租约内应有效")
	}
	if l.Valid(1600) {
		t.Fatal("过期应无效")
	}
	if !Fencing(l, 1600) {
		t.Fatal("过期后应允许 fencing")
	}
	if Fencing(l, 1200) {
		t.Fatal("租约内不应 fencing")
	}
	if Renew(0, 0).UntilMS != 0 {
		t.Fatal("零 ttl 应返回空租约")
	}
}
