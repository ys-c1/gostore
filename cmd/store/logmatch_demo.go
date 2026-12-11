package main

import (
	"fmt"
	"os"

	"gostore/internal/logmatch"
)

// runLogmatchDemo 现场回放题面事故：先用旧缺陷基线展示“1200 任期不符 →
// 领导接受应答 → 300 条已提交记录被覆盖”，再走修复后的严格应答门与
// 提交保护路径。退出码即结论：修复口径全部成立返回 0，否则返回 1。
func runLogmatchDemo() int {
	fmt.Println("================ gostore logmatch 事故现场 ================")
	fmt.Printf("场景：跟随者日志在索引 %d 处任期不符（领导任期 %d / 跟随者旧任期 %d），其后 %d 条已提交记录（索引 %d..%d）\n",
		logmatch.SceneConflictIndex, logmatch.SceneLeaderTerm, logmatch.SceneRogueTerm,
		logmatch.SceneCommittedCount, logmatch.SceneConflictIndex+1, logmatch.SceneTotal)

	legacy := logmatch.RunLegacyIncident()
	fmt.Println("\n[旧链路基线] 受理谓词只看“任期相同 + 应答带匹配水位”，不看 Success 与冲突任期：")
	fmt.Printf("  严格匹配器对跟随者日志检查锚点 (1200, 领导任期%d) 的结果：匹配=%v（false 即任期不符）\n",
		logmatch.SceneLeaderTerm, !legacy.StrictMatcherRejectsAt1200)
	fmt.Printf("  旧领导仍然接受坏应答：%v\n", legacy.LegacyAccepted)
	fmt.Printf("  被覆盖的已提交记录：%d 条，索引区间 %s\n", len(legacy.Overwritten), logmatch.FormatOverwritten(legacy.Overwritten))
	fmt.Printf("  冲突点 1200 本身被分叉后缀替换：%v\n", legacy.ConflictPointReplaced)
	if len(legacy.Overwritten) != logmatch.SceneCommittedCount || !legacy.LegacyAccepted {
		fmt.Fprintln(os.Stderr, "事故基线未精确复现 300 条覆盖，演示口径失效")
		return 1
	}

	rep := logmatch.ReplayFixedIncident()
	fmt.Println("\n[修复后路径] 唯一应答结算入口 Leader.HandleAck 的硬门 + Log 提交保护截断：")
	for i, st := range rep.Steps {
		fmt.Printf("  交换%d %s：锚点=(prevIndex=%d, prevTerm=%d) 携带条目=%d；跟随者锚点检查匹配=%v；领导结论=%s（%s）；结算后 match=%d next=%d\n",
			i+1, st.Step, st.Anchor.PrevIndex, st.Anchor.PrevTerm, st.Carried, st.Follower.Matched,
			st.Decision, st.Decision.Label(), st.MatchAfter, st.NextAfter)
	}
	fmt.Printf("  旧链路式截断（领导日志从 1200 起）被提交保护拦截：err=%v\n", rep.ProtectedErr)
	fmt.Printf("  300 条已提交后缀完好：%v（核对 %d 条，覆盖索引=%v）\n",
		rep.SuffixIntact, rep.SuffixChecked, rep.Overwritten)
	fmt.Printf("  纠偏后分叉跟随者与领导日志逐条一致：%v（rogue match=%d，领导 commit=%d）\n",
		rep.RogueConverged, rep.MatchRogue, rep.CommitIndex)

	ok := rep.BadDecision == logmatch.DecisionRejectFailure &&
		rep.FixDecision == logmatch.DecisionAccept &&
		rep.SuffixIntact && len(rep.Overwritten) == 0 &&
		rep.RogueConverged && rep.MatchRogue == logmatch.SceneTotal &&
		rep.CommitIndex == logmatch.SceneTotal &&
		rep.ProtectedErr != nil
	if !ok {
		fmt.Println("\nLOGMATCH_DEMO_FAIL：修复口径未全部成立")
		return 1
	}
	fmt.Println("\nLOGMATCH_DEMO_OK：任期不符已拒绝，300 条已提交记录零覆盖，分叉副本已收敛")
	return 0
}
