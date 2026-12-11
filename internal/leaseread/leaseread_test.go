package leaseread

import "testing"

func TestReadable(t *testing.T) {
	l := Lease{UntilMS: 1000, Leader: 1}
	if !Readable(l, 900) {
		t.Fatal("租约内应可读")
	}
	if Readable(l, 1000) {
		t.Fatal("到期应不可读")
	}
	e := Extend(l, 900, 200)
	if !Readable(e, 1050) {
		t.Fatal("延长后应可读")
	}
	if Extend(l, 0, 0).UntilMS != 0 {
		t.Fatal("零 ttl 应返回空")
	}
}
