// 事故版本（修复前）的错误切流闸门，仅用于事故对照与验收回放。
//
// 生产路径严禁调用本文件中的函数：它们精确复现了“从三节点扩到五节点时
// 只算新集合多数派”的缺陷——只要 New 集合拿到 Quorum(len(New)) 张赞成票
// 就切流，完全不检查 Old 集合是否达到多数派。
//
// 3→5 事故票集 {1,4,5}（协调节点 1 + 两个新节点 4、5；旧节点 2、3 未确认）：
//
//	LegacyCutDecision: NewYes=3 NewNeed=3 -> cut=true   （错误：提前切流）
//	CountJoint:       OldYes=1 OldNeed=2 -> JointMet=false（正确：必须等待）
//
// 验收驱动在同一条脚本时间线上分别跑旧闸门与联合闸门，用对照结果证明
// 根因与修复的因果关系。
package member

// LegacyCutDecision 复现旧实现的切流判定。
//
// 参数 newMembers 是新集合成员，votes 是“节点 -> 是否赞成”票单。
// 返回新集合赞成数、新集合多数派门槛与是否（错误地）允许切流。
// 该函数不读取、不统计旧集合票，这正是事故根因。
func LegacyCutDecision(newMembers []int, votes map[int]bool) (newYes, newNeed int, cut bool) {
	newNeed = Quorum(len(newMembers))
	seen := make(map[int]struct{}, len(newMembers))
	for _, id := range newMembers {
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		if votes[id] {
			newYes++
		}
	}
	cut = len(newMembers) > 0 && newYes >= newNeed
	return newYes, newNeed, cut
}

// LegacyJointQuorumOnlyNew 是更贴近事故代码形态的入口：给定新旧集合与
// 全部票单，旧逻辑直接用新集合多数派作为唯一提交/切流条件。
func LegacyJointQuorumOnlyNew(s Set, votes map[int]bool) bool {
	_, _, cut := LegacyCutDecision(s.New, votes)
	return cut
}
