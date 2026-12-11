package term

import "testing"

func TestVote(t *testing.T) {
	s := &State{Term: 3, VotedFor: -1}
	if !Vote(s, 1, 3) {
		t.Fatal("首次投票应成功")
	}
	if Vote(s, 2, 3) {
		t.Fatal("已投票不应改投")
	}
	if !Vote(s, 2, 4) {
		t.Fatal("更高任期应改投")
	}
	if s.Term != 4 || s.VotedFor != 2 {
		t.Fatalf("状态不对：%+v", s)
	}
	if StepDown(s, 4) {
		t.Fatal("同任期不应降级")
	}
	if !StepDown(s, 9) || s.VotedFor != -1 {
		t.Fatal("更高任期应降级并清票")
	}
}
