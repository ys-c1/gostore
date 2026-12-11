package member

import (
	"sync"
	"sync/atomic"
	"testing"
)

// mjIncidentSet 是题面的 3→5 扩容集合。
func mjIncidentSet() Set {
	return Set{Old: []int{1, 2, 3}, New: []int{1, 2, 3, 4, 5}}
}

// TestIncidentVotePattern 精确复现题面票型：{1,4,5} 三张票只满足新集合
// 多数派（3/5），旧集合只有节点 1 确认（1/3 < 2）。旧闸门必须误切，
// 联合闸门必须拒绝；等旧节点 2、3 补齐后联合闸门才放行。
func TestIncidentVotePattern(t *testing.T) {
	s := mjIncidentSet()

	early := map[int]bool{1: true, 4: true, 5: true}
	wantOldNeed, wantNewNeed := JointQuorum(s)
	oldYes := countSetQuorum(s.Old, early).Yes
	newYes, newNeed, legacyCut := LegacyCutDecision(s.New, early)
	jt := CountJoint(s, early)

	if wantOldNeed != 2 || wantNewNeed != 3 || jt.Old.Need != wantOldNeed || newNeed != wantNewNeed {
		t.Fatalf("门槛应为旧 2 / 新 3，实际 JointQuorum=(%d,%d)，计票 Old.Need=%d New.Need=%d",
			wantOldNeed, wantNewNeed, jt.Old.Need, newNeed)
	}
	if oldYes != 1 {
		t.Fatalf("早期旧集合赞成应为 1（仅节点 1），实际 %d", oldYes)
	}
	if newYes != 3 || !legacyCut {
		t.Fatalf("旧闸门应凭新集合 3/5 误判切流：yes=%d need=%d cut=%v", newYes, newNeed, legacyCut)
	}
	if jt.Old.Yes != 1 || jt.Old.Met {
		t.Fatalf("旧集合 1/3 不应满足多数派：%+v", jt.Old)
	}
	if !jt.New.Met || jt.New.Yes != 3 {
		t.Fatalf("新集合 3/5 应满足多数派：%+v", jt.New)
	}
	if jt.JointMet {
		t.Fatal("两套多数派未同时满足，联合闸门必须拒绝切流")
	}

	// 旧集合再补一张票（节点 2 确认）即达到旧多数派 2/3；
	// 此时新集合仍为 {1,4,5}=3/5，联合条件首次成立。
	withOldTwo := map[int]bool{1: true, 2: true, 4: true, 5: true}
	jt2 := CountJoint(s, withOldTwo)
	if !jt2.Old.Met || jt2.Old.Yes != 2 || !jt2.JointMet {
		t.Fatalf("旧集合 2/3 + 新集合 3/5 应满足联合共识：%+v", jt2)
	}

	// 题面时间线里两个未确认旧节点 2、3 最终都确认，全部五票到齐。
	full := map[int]bool{1: true, 2: true, 3: true, 4: true, 5: true}
	jt3 := CountJoint(s, full)
	if jt3.Old.Yes != 3 || jt3.New.Yes != 5 || !jt3.JointMet {
		t.Fatalf("五票到齐后应两套全满足：%+v", jt3)
	}
	if cut := LegacyJointQuorumOnlyNew(s, early); !cut {
		t.Fatal("对照：旧逻辑在早期票型下应返回切流 true")
	}
}

// TestJointQuorumMatrix 对新旧集合尺寸 n=1..9 枚举 q-1/q/q+1 三个
// 关键位置，验证联合判定的算术在奇数、偶数规模下都正确，且没有
// “偶数 n 把一半当多数派”的退化。
func TestJointQuorumMatrix(t *testing.T) {
	for oldN := 1; oldN <= 9; oldN++ {
		for newN := 1; newN <= 9; newN++ {
			s := Set{Old: mjIDRange(1, oldN), New: mjIDRange(100, newN)} // 不相交，便于独立造票
			qo, qn := Quorum(oldN), Quorum(newN)

			cases := []struct {
				name      string
				oldYes    int
				newYes    int
				wantJoint bool
			}{
				{"old-q-1/new-q", mjMax0(qo - 1), qn, false},
				{"old-q/new-q-1", qo, mjMax0(qn - 1), false},
				{"both-q", qo, qn, true},
				{"both-q+1", mjMinN(qo+1, oldN), mjMinN(qn+1, newN), true},
				{"all-yes", oldN, newN, true},
				{"none", 0, 0, false},
			}
			for _, tc := range cases {
				votes := map[int]bool{}
				for _, id := range s.Old[:tc.oldYes] {
					votes[id] = true
				}
				for _, id := range s.New[:tc.newYes] {
					votes[id] = true
				}
				got := CountJoint(s, votes)
				if got.JointMet != tc.wantJoint {
					t.Fatalf("o=%d n=%d case=%s：JointMet=%v 期望 %v（old=%+v new=%+v）",
						oldN, newN, tc.name, got.JointMet, tc.wantJoint, got.Old, got.New)
				}
				if got.Old.Need != qo || got.New.Need != qn {
					t.Fatalf("门槛错误 o=%d n=%d：%d/%d", oldN, newN, got.Old.Need, got.New.Need)
				}
			}
		}
	}
}

// TestSameSizeBoundary 专门覆盖“成员数不变”边界：等基数、同集合空转、
// 等基数替换（完全不相交）、等基数部分交集，四种形态都不得退化。
func TestSameSizeBoundary(t *testing.T) {
	// 1) Old == New：3→3 空转变更，两套统计来自同一票集，
	//    q=2；两张赞成即联合满足（等价普通多数派，不被特殊路径放宽/收紧）。
	same := Set{Old: []int{1, 2, 3}, New: []int{1, 2, 3}}
	jt := CountJoint(same, map[int]bool{1: true, 2: true})
	if jt.Old.Need != 2 || jt.New.Need != 2 || !jt.JointMet {
		t.Fatalf("同集合等基数空转应 2 票满足：%+v", jt)
	}
	if jt.Old.Yes != 2 || jt.New.Yes != 2 {
		t.Fatalf("交集节点票应在两套各计一次：old=%d new=%d", jt.Old.Yes, jt.New.Yes)
	}
	if CountJoint(same, map[int]bool{1: true}).JointMet {
		t.Fatal("同集合仅 1/3 不应满足")
	}

	// 2) 等基数完全替换 O={1,2,3} -> N={4,5,6}（Safe 语义下无交集）：
	//    必须分别拿到旧 2 票与新 2 票，共 4 个不同节点；只满足一侧不得切流。
	swap := Set{Old: []int{1, 2, 3}, New: []int{4, 5, 6}}
	if Safe(swap) {
		t.Fatal("完全不相交的等基数替换 Safe 应为 false（通信交集缺失）")
	}
	onlyOld := map[int]bool{1: true, 2: true}
	if CountJoint(swap, onlyOld).JointMet {
		t.Fatal("等基数替换只满足旧多数派不得联合通过")
	}
	bothSides := map[int]bool{1: true, 2: true, 4: true, 5: true}
	jt2 := CountJoint(swap, bothSides)
	if !jt2.JointMet || jt2.Old.Yes != 2 || jt2.New.Yes != 2 {
		t.Fatalf("等基数替换两侧各 2 票应通过：%+v", jt2)
	}

	// 3) 等基数部分交集 O={1,2,3} -> N={1,4,5}：共享节点 1 的票两边各计。
	overlap := Set{Old: []int{1, 2, 3}, New: []int{1, 4, 5}}
	// 票 {1,2,4}：旧侧 {1,2}=2/3 满足；新侧 {1,4}=2/3 满足。
	jt3 := CountJoint(overlap, map[int]bool{1: true, 2: true, 4: true})
	if !jt3.JointMet {
		t.Fatalf("等基数部分交集应联合通过：%+v", jt3)
	}
	// 票 {1,4,5}：新侧 3/3 满足，旧侧只有 {1}=1/3 不满足（事故同构）。
	jt4 := CountJoint(overlap, map[int]bool{1: true, 4: true, 5: true})
	if jt4.JointMet || jt4.New.Met != true || jt4.Old.Met != false {
		t.Fatalf("等基数下只满足新侧必须拒绝：%+v", jt4)
	}

	// 4) 最小等基数 n=1：O={1} -> N={1} 一票即过；O={1}->N={2}
	//    必须旧 1 票 + 新 1 票（两个节点）。
	if !CountJoint(Set{Old: []int{1}, New: []int{1}}, map[int]bool{1: true}).JointMet {
		t.Fatal("n=1 同集合一票应通过")
	}
	minSwap := Set{Old: []int{1}, New: []int{2}}
	if CountJoint(minSwap, map[int]bool{1: true}).JointMet {
		t.Fatal("n=1 替换只有旧票不得通过")
	}
	if !CountJoint(minSwap, map[int]bool{1: true, 2: true}).JointMet {
		t.Fatal("n=1 替换两侧各一票应通过")
	}
}

// TestBallotConcurrent 让大量 goroutine 并发投票与观测，
// 校验每个快照自洽（计数不越界、JointMet 与两侧 Met 等价），且终态与
// 按固定立场串行复算一致。投票组与观测组分别同步，配合 -race 运行。
func TestBallotConcurrent(t *testing.T) {
	s := mjIncidentSet()
	b, err := NewJointBallot(s)
	if err != nil {
		t.Fatal(err)
	}
	stance := map[int]bool{1: true, 2: true, 3: true, 4: true, 5: true}

	var voterWG, observerWG sync.WaitGroup
	var observations, violations atomic.Int64
	stop := make(chan struct{})

	for o := 0; o < 8; o++ {
		observerWG.Add(1)
		go func() {
			defer observerWG.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				jt := b.Tally()
				observations.Add(1)
				if !mjSnapshotConsistent(s, jt) {
					violations.Add(1)
				}
			}
		}()
	}

	const workers, rounds = 16, 60
	for w := 0; w < workers; w++ {
		voterWG.Add(1)
		go func() {
			defer voterWG.Done()
			for r := 0; r < rounds; r++ {
				for id := 1; id <= 5; id++ {
					b.Vote(id, stance[id])
				}
			}
		}()
	}
	voterWG.Wait()
	close(stop)
	observerWG.Wait()

	if violations.Load() != 0 {
		t.Fatalf("并发快照自洽违例 %d 次（观测 %d）", violations.Load(), observations.Load())
	}
	want := CountJoint(s, stance)
	got := b.Tally()
	if got != want {
		t.Fatalf("终态票数与串行复算不一致：got=%+v want=%+v", got, want)
	}
	if !got.JointMet || got.Old.Yes != 3 || got.New.Yes != 5 {
		t.Fatalf("终态应为五票全满足：%+v", got)
	}
	if observations.Load() == 0 {
		t.Fatal("应产生并发观测样本")
	}
	t.Logf("并发观测=%d 违例=0 终态一致", observations.Load())
}

func mjSnapshotConsistent(s Set, jt JointTally) bool {
	if jt.Old.Size != len(s.Old) || jt.New.Size != len(s.New) {
		return false
	}
	if jt.Old.Need != Quorum(len(s.Old)) || jt.New.Need != Quorum(len(s.New)) {
		return false
	}
	if jt.Old.Yes < 0 || jt.Old.Yes > jt.Old.Size || jt.New.Yes < 0 || jt.New.Yes > jt.New.Size {
		return false
	}
	if jt.Old.Met != (jt.Old.Yes >= jt.Old.Need) || jt.New.Met != (jt.New.Yes >= jt.New.Need) {
		return false
	}
	return jt.JointMet == (jt.Old.Met && jt.New.Met)
}

// TestManagerSerializedTransitions 验证 Manager 串行化、版本推进与
// 3→5→3 的扩缩容交替（含收缩时 Old 集合为 5、New 为 3 的联合门槛）。
func TestManagerSerializedTransitions(t *testing.T) {
	m, err := NewManager([]int{1, 2, 3})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := m.Begin(Set{Old: []int{1, 2, 3}, New: []int{1, 2, 3, 4, 5}}); err != nil {
		t.Fatal(err)
	}
	// 活动变更期间再次 Begin 必须被拒绝。
	if _, err := m.Begin(Set{Old: []int{1, 2, 3}, New: []int{1, 2, 3, 4}}); err != ErrChangeActive {
		t.Fatalf("活动期间 Begin 应返回 ErrChangeActive，实际 %v", err)
	}
	ch := m.ActiveChange()
	// 早期票 {1,4,5}：联合不满足，CommitJoint 必须失败且阶段不变。
	ch.AckJoint(1, true)
	ch.AckJoint(4, true)
	ch.AckJoint(5, true)
	if ok, _ := ch.CommitJoint(); ok {
		t.Fatal("旧集合未达多数派时不得提交联合配置")
	}
	if ch.CutAllowed() {
		t.Fatal("联合未提交时 CutAllowed 必须为 false")
	}
	ch.AckJoint(2, true)
	ch.AckJoint(3, true)
	if ok, jt := ch.CommitJoint(); !ok || !jt.JointMet {
		t.Fatalf("两套多数派满足后应提交联合配置：ok=%v jt=%+v", ok, jt)
	}
	if !ch.CutAllowed() || ch.Stage() != StageJointCommitted {
		t.Fatal("联合提交后应允许切流且阶段正确")
	}
	for id := 1; id <= 5; id++ {
		ch.AckNew(id, true)
	}
	if ok, nt := ch.CommitNew(); !ok || !nt.Met {
		t.Fatalf("C_New 五票应提交：ok=%v tally=%+v", ok, nt)
	}
	members, rev, rec, err := m.Complete(ch)
	if err != nil {
		t.Fatal(err)
	}
	if rev != 1 || len(members) != 5 {
		t.Fatalf("完成扩容后版本/成员错误：rev=%d members=%v", rev, members)
	}
	if rec.OldYes != 3 || rec.OldNeed != 2 || rec.NewYes != 5 || rec.NewNeed != 3 {
		t.Fatalf("历史记录票数错误：%+v", rec)
	}

	// 收缩 5→3：Old=五节点(q=3)，New={1,2,3}(q=2)。
	ch2, err := m.Begin(Set{Old: []int{1, 2, 3, 4, 5}, New: []int{1, 2, 3}})
	if err != nil {
		t.Fatal(err)
	}
	for id := 1; id <= 5; id++ {
		ch2.AckJoint(id, true)
	}
	if ok, _ := ch2.CommitJoint(); !ok {
		t.Fatal("收缩联合投票五票到齐应通过（旧侧 5/5≥3，新侧 3/3≥2）")
	}
	for id := 1; id <= 3; id++ {
		ch2.AckNew(id, true)
	}
	if ok, _ := ch2.CommitNew(); !ok {
		t.Fatal("收缩 C_New 三票应通过")
	}
	members, rev, _, err = m.Complete(ch2)
	if err != nil || rev != 2 || len(members) != 3 {
		t.Fatalf("收缩完成错误：rev=%d members=%v err=%v", rev, members, err)
	}
	if len(m.History()) != 2 {
		t.Fatalf("历史应有 2 条，实际 %d", len(m.History()))
	}

	// 非法集合被拒绝且不占用活动槽。
	if _, err := m.Begin(Set{Old: nil, New: []int{1}}); err == nil {
		t.Fatal("空集合应报错")
	}
	if m.ActiveChange() != nil {
		t.Fatal("失败的 Begin 不应留下活动变更")
	}
}

// TestChangeStateMachineStageGuards 验证阶段守卫：未联合提交不能提交 New。
func TestChangeStateMachineStageGuards(t *testing.T) {
	ch, err := NewChange(1, []int{1, 2, 3}, mjIncidentSet())
	if err != nil {
		t.Fatal(err)
	}
	for id := 1; id <= 5; id++ {
		ch.AckNew(id, true) // 提前投 C_New
	}
	if ok, _ := ch.CommitNew(); ok {
		t.Fatal("联合阶段未提交时不得提交 C_New")
	}
	for id := 1; id <= 5; id++ {
		ch.AckJoint(id, true)
	}
	if ok, _ := ch.CommitJoint(); !ok {
		t.Fatal("全票联合应提交")
	}
	if ok, _ := ch.CommitNew(); !ok {
		t.Fatal("联合提交且 New 全票后 C_New 应提交")
	}
	if ch.Stage() != StageComplete || ch.CompletedAt().IsZero() {
		t.Fatal("阶段应为 Complete 且记录完成时间")
	}
}

func mjIDRange(start, n int) []int {
	out := make([]int, n)
	for i := range out {
		out[i] = start + i
	}
	return out
}

func mjMax0(v int) int {
	if v < 0 {
		return 0
	}
	return v
}

func mjMinN(a, b int) int {
	if a < b {
		return a
	}
	return b
}

// BenchmarkCountJoint 覆盖题面 3→5 票单的确定性联合计票成本。
func BenchmarkCountJoint(b *testing.B) {
	s := mjIncidentSet()
	votes := map[int]bool{1: true, 2: true, 3: true, 4: true, 5: true}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = CountJoint(s, votes)
	}
}
