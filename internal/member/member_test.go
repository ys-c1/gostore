package member

import "testing"

func TestMember(t *testing.T) {
	if Quorum(5) != 3 || Quorum(0) != 0 {
		t.Fatalf("多数派不对：%d %d", Quorum(5), Quorum(0))
	}
	o, n := JointQuorum(Set{Old: []int{1, 2, 3}, New: []int{1, 2, 3, 4}})
	if o != 2 || n != 3 {
		t.Fatalf("联合多数派不对：%d %d", o, n)
	}
	if !Safe(Set{Old: []int{1, 2}, New: []int{2, 3}}) {
		t.Fatal("有交集应安全")
	}
	if Safe(Set{Old: []int{1}, New: []int{2}}) {
		t.Fatal("无交集不安全")
	}
}
