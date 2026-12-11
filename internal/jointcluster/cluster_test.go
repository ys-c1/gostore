package jointcluster

import (
	"testing"
	"time"

	"gostore/internal/member"
)

// TestIncidentPairNumbers 用题面规模（3→5、300 写、脚本慢票 2ms）
// 对照两条路径的硬数字：旧闸门必须精确复现 300 丢失，联合闸门必须 0 丢失
// 且变更在 2 秒内完成。
func TestIncidentPairNumbers(t *testing.T) {
	cfg := DefaultConfig()
	cfg.SlowAckDelay = 2 * time.Millisecond
	pair, err := RunPair(cfg)
	if err != nil {
		t.Fatal(err)
	}

	l := pair.Legacy
	if !l.Pass {
		t.Fatalf("旧路径应精确复现事故：%s", l.Detail)
	}
	if !l.EarlyLegacyCut || l.EarlyJointCut {
		t.Fatalf("早期票型下旧闸门应切、联合闸门应拒：legacyCut=%v jointCut=%v",
			l.EarlyLegacyCut, l.EarlyJointCut)
	}
	if l.Early.OldYes != 1 || l.Early.OldNeed != 2 || l.Early.NewYes != 3 || l.Early.NewNeed != 3 {
		t.Fatalf("早期票数不符合题面：%+v", l.Early)
	}
	if l.Recovery == nil || l.Recovery.Missing != 300 || l.Lost != 300 {
		t.Fatalf("旧路径应丢失 300：recovery=%+v lost=%d", l.Recovery, l.Lost)
	}

	f := pair.Fixed
	if !f.Pass {
		t.Fatalf("修复路径必须满足全部硬门：%s", f.Detail)
	}
	if f.EarlyJointCut {
		t.Fatal("联合路径在早期 {1,4,5} 票型下不得切流")
	}
	if !f.JointCommitted || !f.NewCommitted || !f.Completed {
		t.Fatalf("两阶段状态机应走完全程：joint=%v new=%v completed=%v",
			f.JointCommitted, f.NewCommitted, f.Completed)
	}
	if f.Final.OldYes != 3 || f.Final.OldNeed != 2 || f.Final.NewYes != 5 || f.Final.NewNeed != 3 || !f.Final.JointMet {
		t.Fatalf("最终联合票数错误：%+v", f.Final)
	}
	if f.Recovery == nil || !f.Recovery.Consistent || f.Recovery.Missing != 0 || f.Recovery.Mismatch != 0 || f.Lost != 0 {
		t.Fatalf("修复路径必须零丢失且载荷一致：recovery=%+v lost=%d", f.Recovery, f.Lost)
	}
	if !f.WithinDeadline || f.ChangeElapsedMS > f.DeadlineMS || f.ChangeElapsedMS > 2000 {
		t.Fatalf("变更耗时 %.3fms 超过预算 %.0fms", f.ChangeElapsedMS, f.DeadlineMS)
	}
	if f.CatchUpCopiedRecords != 300*3 {
		t.Fatalf("应向 {1,4,5} 追平 900 份帧，实际 %d", f.CatchUpCopiedRecords)
	}
	t.Logf("LEGACY: %s", l.Detail)
	t.Logf("FIXED : %s", f.Detail)
}

// TestIncidentTimingBudgetRepeated 多次回放确认变更耗时稳定在 2 秒门内，
// 且不依赖偶然调度（使用默认 40ms 脚本延迟的缩小版）。
func TestIncidentTimingBudgetRepeated(t *testing.T) {
	cfg := DefaultConfig()
	cfg.SlowAckDelay = 10 * time.Millisecond
	for i := 0; i < 5; i++ {
		pair, err := RunPair(cfg)
		if err != nil {
			t.Fatal(err)
		}
		if !pair.Fixed.Pass || !pair.Fixed.WithinDeadline {
			t.Fatalf("第 %d 次回放未过门：%s", i+1, pair.Fixed.Detail)
		}
		if pair.Fixed.ChangeElapsedMS > 500 { // 10ms 延迟 + 开销，留足调度余量
			t.Fatalf("第 %d 次变更耗时异常：%.2fms", i+1, pair.Fixed.ChangeElapsedMS)
		}
	}
}

// TestVoteDrillConsistency 并发投票/观测演练：零快照违例，终态等于串行复算。
func TestVoteDrillConsistency(t *testing.T) {
	r := RunVoteDrill(16, 25, 8, 500)
	if r.Violations != 0 {
		t.Fatalf("并发快照违例 %d（观测 %d）", r.Violations, r.Observations)
	}
	if !r.CanonicalMatch || !r.FinalJointMet || r.FinalOldYes != 3 || r.FinalNewYes != 5 {
		t.Fatalf("终态票数不一致：%+v", r)
	}
	if r.Observations != int64(8*500) {
		t.Fatalf("观测样本数错误：%d", r.Observations)
	}
}

// TestChangeDrillConsistency 并发变更演练：每个变更都完整完成且票数一致。
func TestChangeDrillConsistency(t *testing.T) {
	r := RunChangeDrill(16, 8, 8, 200)
	if r.Changes != 16*8 {
		t.Fatalf("并发变更数应为 128，实际 %d", r.Changes)
	}
	if r.Violations != 0 {
		t.Fatalf("并发观测违例 %d（观测 %d）", r.Violations, r.Observations)
	}
	if !r.AllComplete || !r.CanonicalCounts || r.TallyMismatches != 0 || r.CheckedChanges != 128 {
		t.Fatalf("并发变更终态不一致：%+v", r)
	}
}

// TestSameSizeBoundaryReplay 在集群模型层面验证成员数不变边界：
// 等基数替换 O={1,2,3}->N={4,5,6}（无交集）时，只有两侧各够多数才完成；
// 等基数同集合空转不退化。
func TestSameSizeBoundaryReplay(t *testing.T) {
	// 直接用 member 状态机走一遍等基数完全替换。
	mgr, err := member.NewManager([]int{1, 2, 3})
	if err != nil {
		t.Fatal(err)
	}
	ch, err := mgr.Begin(member.Set{Old: []int{1, 2, 3}, New: []int{4, 5, 6}})
	if err != nil {
		t.Fatal(err)
	}
	// 只有旧侧两票 {1,2}：联合不得提交。
	ch.AckJoint(1, true)
	ch.AckJoint(2, true)
	if ok, _ := ch.CommitJoint(); ok {
		t.Fatal("等基数替换只满足旧侧不得提交联合配置")
	}
	// 补齐新侧两票 {4,5}（旧侧仍只有 {1,2}=2/3 已满足）。
	ch.AckJoint(4, true)
	ch.AckJoint(5, true)
	if ok, jt := ch.CommitJoint(); !ok || !jt.JointMet {
		t.Fatalf("两侧各 2 票应满足联合：ok=%v jt=%+v", ok, jt)
	}
	for _, id := range []int{4, 5, 6} {
		ch.AckNew(id, true)
	}
	if ok, _ := ch.CommitNew(); !ok {
		t.Fatal("新集合 3 票应提交 C_New")
	}
	members, rev, _, err := mgr.Complete(ch)
	if err != nil || rev != 1 || len(members) != 3 || members[0] != 4 {
		t.Fatalf("等基数替换完成错误：members=%v rev=%d err=%v", members, rev, err)
	}
}
